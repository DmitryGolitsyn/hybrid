//! Process lifecycle for hybrid-runtime. No global dependency container.
#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]
#![deny(missing_docs)]
pub mod config;
/// Application error carried across asynchronous worker and resource boundaries.
pub type Error = Box<dyn std::error::Error + Send + Sync>;
/// Host result, defaulting to successful completion without a value.
pub type Result<T = ()> = std::result::Result<T, Error>;
mod request;
pub use request::{AskError, Delivery, HandlerFailure, Requests, ScopedRequests};
mod health;
mod process;
mod worker;
#[cfg(feature = "http")]
use axum::Router;
use config::Live;
use health::{Check, Health};
pub use health::{HealthCheck, Observation, Probe, ProbeStatus, Readiness};
#[cfg(feature = "http")]
pub use hybrid_runtime::service::Service;
pub use process::{
    CleanupFailure, Failure, Host, Shutdown, ShutdownFailure, StartupPhase, StartupTimeout,
    StopReason,
};
use std::{future::Future, num::NonZeroUsize, pin::Pin, sync::Arc, time::Duration};
use tokio::sync::{mpsc, watch};
pub use worker::{Registration, Restart, Worker, WorkerContext, WorkerExit};
pub(crate) type BoxTask = Pin<Box<dyn Future<Output = Result> + Send>>;
type Cleanup = Box<dyn FnOnce() -> BoxTask + Send>;

/// An owned dependency. Acquisition must be cancellation-safe until it returns.
pub trait Resource: Send + 'static {
    /// Cloneable capability given to the application while the resource is open.
    type Handle: Clone + Send + 'static;
    /// Acquire the handle. Clean up partial acquisition if the future is cancelled.
    fn open(self) -> impl Future<Output = Result<Self::Handle>> + Send;
    /// Release the managed handle during shutdown or startup rollback.
    fn close(handle: Self::Handle) -> impl Future<Output = Result> + Send;
}
/// Collect resources, checks, workers and the optional HTTP server during bootstrap.
pub struct Startup {
    resources: Vec<(&'static str, Cleanup)>,
    workers: Vec<Registration>,
    checks: Vec<Check>,
    health: Arc<Health>,
    #[cfg(feature = "http")]
    server: Option<(Service, TcpListener, Router)>,
}
impl Startup {
    /// Acquire a resource and register its cleanup before returning the handle.
    pub async fn open<R: Resource>(&mut self, resource: R) -> Result<R::Handle> {
        let handle = resource.open().await?;
        Ok(self.manage(handle, R::close))
    }
    /// Adapt an existing library handle. Register before the next await.
    pub fn manage<T, F, Fut>(&mut self, handle: T, close: F) -> T
    where
        T: Clone + Send + 'static,
        F: FnOnce(T) -> Fut + Send + 'static,
        Fut: Future<Output = Result> + Send + 'static,
    {
        let owned = handle.clone();
        self.on_shutdown_named(std::any::type_name::<T>(), move || close(owned));
        handle
    }
    /// Register an asynchronous cleanup callback. Later registrations close first.
    pub fn on_shutdown<F, Fut>(&mut self, close: F)
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result> + Send + 'static,
    {
        self.on_shutdown_named(std::any::type_name::<F>(), close);
    }
    /// Name a cleanup callback so failures identify the resource without logging its contents.
    pub fn on_shutdown_named<F, Fut>(&mut self, name: &'static str, close: F)
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result> + Send + 'static,
    {
        self.resources
            .push((name, Box::new(move || Box::pin(close()))));
    }
    /// Register a critical worker with restart disabled. Configure the returned registration as
    /// needed.
    pub fn worker(&mut self, worker: impl Worker) -> &mut Registration {
        self.workers.push(Registration::new(worker));
        self.workers.last_mut().unwrap()
    }
    /// Supervise a function returning its own error type.
    pub fn try_worker<F, Fut, E>(&mut self, worker: F) -> &mut Registration
    where
        F: Fn(WorkerContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<(), E>> + Send + 'static,
        E: Into<Error>,
    {
        self.worker(move |ctx| {
            let job = worker(ctx);
            async move { job.await.map_err(Into::into) }
        })
        .named(std::any::type_name::<F>())
    }
    /// Create a bounded FIFO with one managed consumer. Await send() for backpressure.
    pub fn queue<T, F, Fut>(
        &mut self,
        capacity: NonZeroUsize,
        handler: F,
    ) -> Result<mpsc::Sender<T>>
    where
        T: Send + 'static,
        F: Fn(T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result> + Send + 'static,
    {
        if capacity.get() > tokio::sync::Semaphore::MAX_PERMITS {
            return Err("queue capacity exceeds runtime limit".into());
        }
        let (sender, inbox) = mpsc::channel(capacity.get());
        self.mailbox(inbox, NonZeroUsize::MIN, handler);
        Ok(sender)
    }
    /// Drain after HTTP and all external producers. Keep at least one sender while running.
    pub fn mailbox<T, F, Fut>(
        &mut self,
        inbox: mpsc::Receiver<T>,
        parallelism: NonZeroUsize,
        handler: F,
    ) where
        T: Send + 'static,
        F: Fn(T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result> + Send + 'static,
    {
        self.worker(worker::Mailbox {
            inbox: tokio::sync::Mutex::new(inbox),
            handler,
            parallelism,
            health: self.health.clone(),
        })
        .downstream();
    }
    /// Add a predicate required for readiness. Use a short cancellation-safe check.
    pub fn ready_when(&mut self, check: impl HealthCheck) {
        self.check(std::any::type_name_of_val(&check), check);
    }
    /// The returned handle exposes diagnostics locally, never through public probes.
    pub fn check(&mut self, name: &'static str, check: impl HealthCheck) -> Probe {
        let (probe, check) = health::register(name, check);
        self.checks.push(check);
        probe
    }
    #[cfg(feature = "http")]
    /// Bind an application router and register it with the managed HTTP service.
    pub async fn http(&mut self, address: SocketAddr, router: Router) -> Result {
        self.serve(
            Service::new(NonZeroUsize::new(64).unwrap()),
            TcpListener::bind(address).await?,
            router,
        )
    }
    #[cfg(feature = "http")]
    /// Register an existing listener, service policy and router for managed shutdown.
    pub fn serve(&mut self, service: Service, listener: TcpListener, router: Router) -> Result {
        if self.server.is_some() {
            return Err("duplicate HTTP server".into());
        }
        self.server = Some((service, listener, router));
        Ok(())
    }
    /// Only reload settings designed to change while the process runs.
    pub async fn watch<T, F, Fut>(&mut self, period: Duration, load: F) -> Result<Live<T>>
    where
        T: Send + Sync + 'static,
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<T>> + Send,
    {
        if period < Duration::from_millis(10) || period > Duration::from_secs(86400) {
            return Err("invalid reload interval".into());
        }
        let (sender, receiver) = watch::channel(Arc::new(load().await?));
        self.worker(Reload {
            sender,
            period,
            load,
            health: self.health.clone(),
        });
        Ok(Live(receiver))
    }
}
struct Reload<T, F> {
    sender: watch::Sender<Arc<T>>,
    period: Duration,
    load: F,
    health: Arc<Health>,
}
impl<T, F, Fut> Worker for Reload<T, F>
where
    T: Send + Sync + 'static,
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<T>> + Send,
{
    async fn run(&self, ctx: WorkerContext) -> Result {
        ctx.ready();
        loop {
            tokio::select! {biased;_=ctx.stopping()=>return Ok(()),_=tokio::time::sleep(self.period)=>{}}
            tokio::select! {
                biased;
                _=ctx.stopping()=>return Ok(()),
                updated=tokio::time::timeout(Duration::from_secs(3),(self.load)())=>match updated{
                    Ok(Ok(value))=>{self.sender.send_replace(Arc::new(value));}
                    _=>{self.health.invalid.fetch_add(1,std::sync::atomic::Ordering::Relaxed);}
                }
            }
        }
    }
}
#[cfg(feature = "recovery")]
pub mod recovery;
#[cfg(feature = "otlp")]
mod telemetry;

#[cfg(feature = "http")]
use {std::net::SocketAddr, tokio::net::TcpListener};

/// Caller-owned subscribers and global providers are never shut down here.
async fn observe<F: Future>(_name: &'static str, work: F) -> F::Output {
    #[cfg(feature = "telemetry")]
    let work = {
        use opentelemetry::{
            global,
            trace::{FutureExt, TraceContextExt, Tracer},
            Context,
        };
        work.with_context(Context::current_with_span(
            global::tracer("hybrid.host").start(_name),
        ))
    };
    #[cfg(feature = "tracing")]
    let work = tracing::Instrument::instrument(
        work,
        tracing::info_span!("hybrid.host", operation = _name),
    );
    work.await
}
