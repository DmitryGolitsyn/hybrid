use crate::{Error, Health, Result, Startup};
use futures_util::FutureExt;
use std::{
    future::{pending, Future},
    panic::AssertUnwindSafe,
    sync::{atomic::Ordering::SeqCst, Arc},
    time::Duration,
};
use tokio::{
    task::JoinSet,
    time::{interval, sleep, timeout_at, Instant},
};
use tokio_util::sync::CancellationToken;
#[cfg(feature = "http")]
use {
    crate::Service,
    std::{net::SocketAddr, num::NonZeroUsize},
    tokio::net::TcpListener,
};

/// Phase still in progress when the startup budget was exhausted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartupPhase {
    /// Setting up the management endpoint.
    Management,
    /// Loading and validating the configuration.
    Configuration,
    /// Opening application resources and registering workers.
    Bootstrap,
    /// Waiting for the required workers to signal readiness.
    Workers,
}

#[derive(Debug, thiserror::Error)]
#[error("startup deadline expired during {phase:?} (budget {budget:?})")]
/// The startup budget elapsed before the host became ready.
pub struct StartupTimeout {
    /// Last startup phase reached.
    pub phase: StartupPhase,
    /// Total configured allowance across startup phases.
    pub budget: Duration,
}

#[derive(Clone, Copy)]
/// Total shutdown budget and the portion reserved for cleanup after draining.
pub struct Shutdown {
    total: Duration,
    reserve: Duration,
}
impl Shutdown {
    /// Require a positive reserve smaller than the total, with a total of at most one day.
    pub fn new(total: Duration, reserve: Duration) -> Result<Self> {
        if reserve.is_zero() || total <= reserve || total > Duration::from_secs(86400) {
            return Err("invalid shutdown budget".into());
        }
        Ok(Self { total, reserve })
    }
}
impl Default for Shutdown {
    fn default() -> Self {
        Self {
            total: Duration::from_secs(28),
            reserve: Duration::from_secs(5),
        }
    }
}
#[derive(Debug, thiserror::Error)]
/// An independent failure while draining work or closing resources.
pub enum CleanupFailure {
    #[error("drain deadline expired")]
    /// The drain deadline expired.
    Deadline,
    #[error("task failed during drain")]
    /// A task failed during the drain.
    Task(#[source] Error),
    #[error("resource {name} failed to close")]
    /// An application cleanup callback failed.
    Resource {
        /// Registered name of the resource.
        name: &'static str,
        #[source]
        /// Original error returned by the closer.
        cause: Error,
    },
}
#[derive(Debug)]
/// Shutdown diagnostics retaining the initiating error and all reported cleanup failures.
pub struct ShutdownFailure {
    /// Original process failure, if shutdown was triggered by an error.
    pub primary: Option<Error>,
    /// Failures observed while shutting down the process.
    pub cleanup: Vec<CleanupFailure>,
}
impl std::fmt::Display for ShutdownFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(err) = &self.primary {
            write!(f, "{err} ")?;
        }
        f.write_str("cleanup")?;
        for error in &self.cleanup {
            write!(f, " [{error}]")?;
        }
        Ok(())
    }
}
impl std::error::Error for ShutdownFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        if let Some(err) = &self.primary {
            Some(err.as_ref())
        } else {
            self.cleanup.first().map(|e| e as _)
        }
    }
}
/// A borrowed view of the primary failure and every independent cleanup failure.
/// Application causes can contain secrets. Only log allowlisted fields.
pub struct Failure<'a> {
    /// Borrowed initiating error when one exists.
    pub primary: Option<&'a (dyn std::error::Error + 'static)>,
    /// Independent failures encountered during cleanup.
    pub cleanup: &'a [CleanupFailure],
}

impl<'a> Failure<'a> {
    /// Works whether or not shutdown also failed. Does not clone or wrap errors.
    pub fn inspect(error: &'a Error) -> Self {
        match error.downcast_ref::<ShutdownFailure>() {
            Some(report) => Self {
                primary: report.primary.as_deref().map(|cause| cause as _),
                cleanup: &report.cleanup,
            },
            None => Self {
                primary: Some(error.as_ref()),
                cleanup: &[],
            },
        }
    }

    /// Search only the primary cause chain. Cap traversal for cyclic third-party errors.
    pub fn find<E: std::error::Error + 'static>(&self) -> Option<&'a E> {
        let mut cause = self.primary?;
        for _ in 0..64 {
            if let Some(value) = cause.downcast_ref::<E>() {
                return Some(value);
            }
            cause = cause.source()?;
        }
        None
    }
}

type Load<F, E> = futures_util::future::MapErr<F, fn(E) -> Error>;

type ConfigFuture<C> = futures_util::future::BoxFuture<'static, Result<C>>;

impl Host<()> {
    /// Infer the settings type from the second argument of bootstrap.
    #[cfg(feature = "confique")]
    pub fn from_env<C, B>(bootstrap: B) -> Host<impl FnOnce() -> ConfigFuture<C>, B>
    where
        C: confique::Config + Send + 'static,
        B: AsyncFnOnce(&mut Startup, C) -> Result,
    {
        Host::new(|| crate::config::from_env::<C>().boxed()).bootstrap(bootstrap)
    }

    /// Merge files, environment and secrets, then validate before acquiring resources.
    pub fn from_sources<C, B>(
        sources: crate::config::Sources,
        bootstrap: B,
    ) -> Host<impl FnOnce() -> ConfigFuture<C>, B>
    where
        C: serde::de::DeserializeOwned + crate::config::Validate + Send + 'static,
        B: AsyncFnOnce(&mut Startup, C) -> Result,
    {
        Host::new(move || async move { Ok(sources.load_detailed::<C>().await?) }.boxed())
            .bootstrap(bootstrap)
    }

    /// Keep a typed loader unchanged. Host::new remains inference-friendly for Ok-only closures.
    pub fn try_load<C, E: Into<Error>, F: Future<Output = std::result::Result<C, E>>>(
        load: impl FnOnce() -> F,
    ) -> Host<impl FnOnce() -> Load<F, E>> {
        use futures_util::TryFutureExt;
        Host::new(move || load().map_err(Into::into as fn(E) -> Error))
    }
    /// Scope a client to managed local queues. A cloned handle keeps the inbox
    /// alive until shutdown starts. The client must not wait for host shutdown.
    pub async fn using<T: Clone, F: Future<Output = Result<V>>, V>(
        setup: impl FnOnce(&mut Startup) -> Result<T>,
        client: impl FnOnce(T) -> F,
    ) -> Result<V> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut outcome = None;
        let app = Host::new(|| std::future::ready(Ok(()))).bootstrap(
            async move |app: &mut Startup, ()| {
                let handle = setup(app)?;
                tx.send((handle, app.health.clone()))
                    .map_err(|_| "client unavailable".into())
            },
        );
        app.run_until(async {
            if let Ok((handle, health)) = rx.await {
                outcome = Some(
                    AssertUnwindSafe(async { client(handle.clone()).await })
                        .catch_unwind()
                        .await
                        .unwrap_or_else(|_| Err("client panicked".into())),
                );
                // A mailbox can observe the last sender dropping on another
                // executor thread before run_until polls Process::stop.
                health.draining.store(true, SeqCst);
                drop(handle);
            } else {
                std::future::pending::<()>().await
            }
        })
        .await?;
        outcome.ok_or("client did not start")?
    }

    /// Run one supervised worker without an empty configuration or bootstrap type.
    pub fn worker(
        worker: impl crate::Worker,
    ) -> Host<
        impl FnOnce() -> std::future::Ready<Result>,
        impl AsyncFnOnce(&mut Startup, ()) -> Result,
    > {
        Host::new(|| std::future::ready(Ok(()))).bootstrap(async move |app: &mut Startup, ()| {
            app.worker(worker);
            Ok(())
        })
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Trigger for a successful shutdown.
pub enum StopReason {
    /// The process received a keyboard interrupt.
    Interrupt,
    /// The process received the Unix termination signal.
    Terminate,
    /// The application requested shutdown through the supplied future.
    Requested,
}
/// Own configuration loading, startup, worker supervision, signal handling and shutdown.
pub struct Host<L, B = ()> {
    #[cfg(feature = "otlp")]
    exporter: Exporter,
    load: L,
    bootstrap: B,
    #[cfg(feature = "http")]
    probes: Option<SocketAddr>,
    startup: Duration,
    shutdown: Shutdown,
}
#[cfg(feature = "otlp")]
enum Exporter {
    Environment,
    External,
}

impl<L, B> Host<L, B> {
    /// Retain the application's provider, even if an OTLP endpoint is set.
    #[cfg(feature = "otlp")]
    pub fn external_telemetry(mut self) -> Self {
        self.exporter = Exporter::External;
        self
    }
}
impl<L> Host<L> {
    /// Supply the asynchronous settings loader. Attach application setup with Self::bootstrap.
    pub fn new(load: L) -> Self {
        Self {
            #[cfg(feature = "otlp")]
            exporter: Exporter::Environment,
            load,
            bootstrap: (),
            #[cfg(feature = "http")]
            probes: None,
            startup: Duration::from_secs(30),
            shutdown: Shutdown::default(),
        }
    }
    /// Register the setup function that receives a startup context and loaded settings.
    pub fn bootstrap<B>(self, bootstrap: B) -> Host<L, B> {
        Host {
            #[cfg(feature = "otlp")]
            exporter: self.exporter,
            load: self.load,
            bootstrap,
            #[cfg(feature = "http")]
            probes: self.probes,
            startup: self.startup,
            shutdown: self.shutdown,
        }
    }
}
impl<L, B, C, F> Host<L, B>
where
    L: FnOnce() -> F,
    F: Future<Output = Result<C>>,
    B: AsyncFnOnce(&mut Startup, C) -> Result,
{
    /// Optional management listener, available even while configuration is loading.
    #[cfg(feature = "http")]
    pub fn probes(mut self, address: SocketAddr) -> Self {
        self.probes = Some(address);
        self
    }
    /// Set one deadline covering all startup phases.
    pub fn startup_timeout(mut self, limit: Duration) -> Self {
        self.startup = limit;
        self
    }
    /// Configure the total shutdown budget and cleanup reserve.
    pub fn shutdown(mut self, policy: Shutdown) -> Self {
        self.shutdown = policy;
        self
    }
    /// Run until a stop signal or failure, then drain and clean up. Use Self::run_report for the
    /// stop reason.
    pub async fn run(self) -> Result {
        self.run_report().await.map(|_| ())
    }
    /// Report the signal only after a successful drain and cleanup.
    pub async fn run_report(self) -> Result<StopReason> {
        #[cfg(unix)]
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        self.drive(async move {
            #[cfg(unix)]
            tokio::select! {
                _ = term.recv()=>Ok(StopReason::Terminate),
                result = tokio::signal::ctrl_c()=>result.map(|_|StopReason::Interrupt),
            }
            #[cfg(not(unix))]
            tokio::signal::ctrl_c().await.map(|_| StopReason::Interrupt)
        })
        .await
    }
    /// The caller owns the signal. Await completion to include resource cleanup.
    pub async fn run_until(self, signal: impl Future<Output = ()>) -> Result {
        self.drive(async move {
            signal.await;
            Ok(StopReason::Requested)
        })
        .await
        .map(|_| ())
    }
    async fn drive(
        self,
        signal: impl Future<Output = std::io::Result<StopReason>>,
    ) -> Result<StopReason> {
        if self.startup.is_zero() || self.startup > Duration::from_secs(86400) {
            return Err("invalid startup deadline".into());
        }
        let mut process = Process::new();
        let health = process.app.health.clone();
        let mut pulse = interval(Duration::from_millis(250));
        let policy = self.shutdown;
        let result = {
            let lifecycle = async {
                let mut phase = StartupPhase::Management;
                let start = async {
                    #[cfg(feature = "http")]
                    if let Some(address) = self.probes {
                        process.monitor(address).await?;
                    }
                    phase = StartupPhase::Configuration;
                    let config = (self.load)().await?;
                    #[cfg(feature = "otlp")]
                    if matches!(self.exporter, Exporter::Environment)
                        && std::env::var_os("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT").is_some()
                    {
                        process.app.otlp()?;
                    }
                    phase = StartupPhase::Bootstrap;
                    crate::observe(
                        "hybrid.bootstrap",
                        (self.bootstrap)(&mut process.app, config),
                    )
                    .await?;
                    phase = StartupPhase::Workers;
                    process.start(policy).await
                };
                tokio::time::timeout(self.startup, start)
                    .await
                    .map_err(|_| StartupTimeout {
                        phase,
                        budget: self.startup,
                    })??;
                process.wait().await
            };
            let lifecycle = AssertUnwindSafe(lifecycle).catch_unwind();
            tokio::pin!(lifecycle, signal);
            loop {
                tokio::select! {biased;
                    reason=&mut signal=>break reason.map_err(Error::from),
                    result=&mut lifecycle=>break result.unwrap_or_else(|_|Err("application panicked".into())).map(|_|StopReason::Requested),
                    _=pulse.tick()=>health.tick(),
                }
            }
        };
        drop(health);
        let cleanup = process.stop(policy).await;
        if cleanup.is_empty() {
            result
        } else {
            Err(ShutdownFailure {
                primary: result.err(),
                cleanup,
            }
            .into())
        }
    }
}

struct Process {
    app: Startup,
    producers: JoinSet<Result>,
    consumers: JoinSet<Result>,
    management: JoinSet<Result>,
    intake: CancellationToken,
    internal: CancellationToken,
    end: CancellationToken,
    force: CancellationToken,
}
impl Process {
    fn new() -> Self {
        Self {
            app: Startup {
                workers: vec![],
                resources: vec![],
                checks: vec![],
                health: Health::new(),
                #[cfg(feature = "http")]
                server: None,
            },
            producers: JoinSet::new(),
            consumers: JoinSet::new(),
            management: JoinSet::new(),
            intake: CancellationToken::new(),
            internal: CancellationToken::new(),
            end: CancellationToken::new(),
            force: CancellationToken::new(),
        }
    }
    #[cfg(feature = "http")]
    fn service(&self, service: Service) -> Service {
        let health = self.app.health.clone();
        service
            .lifecycle(health.clone(), self.force.clone())
            .also_ready_when(move || health.clone().ready())
    }
    #[cfg(feature = "http")]
    async fn monitor(&mut self, address: SocketAddr) -> Result {
        let listener = TcpListener::bind(address).await?;
        let router = self.service(Service::new(NonZeroUsize::MIN)).probes();
        let end = self.end.clone();
        self.management.spawn(async move {
            axum::serve(listener, router)
                .with_graceful_shutdown(end.cancelled_owned())
                .await?;
            Ok(())
        });
        Ok(())
    }
    async fn start(&mut self, policy: Shutdown) -> Result {
        #[cfg(not(feature = "http"))]
        let _ = policy;
        let health = self.app.health.clone();
        let _ = health.checks.set(std::mem::take(&mut self.app.checks));
        let _ = health.critical.set(
            self.app
                .workers
                .iter()
                .filter(|w| w.critical)
                .map(|w| w.ready.clone())
                .collect(),
        );
        for worker in self.app.workers.drain(..) {
            let (tasks, stop) = if worker.downstream {
                (&mut self.consumers, self.internal.clone())
            } else {
                (&mut self.producers, self.intake.clone())
            };
            tasks.spawn(worker.supervise(stop, self.force.clone(), health.clone()));
        }
        while !health.workers_ready() {
            tokio::select! {biased; result=self.wait()=>return result,_=sleep(Duration::from_millis(2))=>{}}
        }
        health.booted.store(true, SeqCst);
        #[cfg(feature = "http")]
        if let Some((service, listener, router)) = self.app.server.take() {
            let service = self.service(service).grace(policy.total - policy.reserve);
            let stop = self.intake.clone();
            self.producers.spawn(async move {
                service
                    .serve(listener, router, stop.clone().cancelled_owned())
                    .await?;
                if !stop.is_cancelled() {
                    return Err("http server stopped".into());
                }
                Ok(())
            });
        }
        Ok(())
    }
    async fn wait(&mut self) -> Result {
        loop {
            tokio::select! {
                Some(done)=self.management.join_next(),if !self.management.is_empty()=>{done??;return Err("probe server stopped".into())},
                Some(done)=self.producers.join_next(),if !self.producers.is_empty()=>done??,
                Some(done)=self.consumers.join_next(),if !self.consumers.is_empty()=>done??,
                _=pending::<()>()=>unreachable!(),
            }
        }
    }
    async fn stop(mut self, policy: Shutdown) -> Vec<CleanupFailure> {
        let deadline = Instant::now() + policy.total;
        let drain = deadline - policy.reserve;
        self.app.health.draining.store(true, SeqCst);
        self.intake.cancel();
        self.app.workers.clear();
        #[cfg(feature = "http")]
        self.app.server.take();
        self.app.checks.clear();
        let mut failures = Vec::new();
        let complete = timeout_at(drain, async {
            finish(&mut self.producers, &mut failures).await;
            self.internal.cancel();
            finish(&mut self.consumers, &mut failures).await;
        })
        .await
        .is_ok();
        if !complete {
            self.app.health.forced.fetch_add(1, SeqCst);
            self.internal.cancel();
            self.force.cancel();
            failures.push(CleanupFailure::Deadline);
            let _ = timeout_at(drain + policy.reserve / 4, async {
                finish(&mut self.producers, &mut failures).await;
                finish(&mut self.consumers, &mut failures).await;
            })
            .await;
            self.producers.shutdown().await;
            self.consumers.shutdown().await;
        }
        self.end.cancel();
        let _ = timeout_at(
            Instant::now() + deadline.saturating_duration_since(Instant::now()) / 8,
            finish(&mut self.management, &mut failures),
        )
        .await;
        self.management.shutdown().await;
        if let Some(health) = Arc::get_mut(&mut self.app.health) {
            health.checks.take();
        }
        while let Some((name, close)) = self.app.resources.pop() {
            let now = Instant::now();
            let remaining = deadline.saturating_duration_since(now);
            let share = remaining / (self.app.resources.len() as u32 + 1);
            let job = crate::observe(
                "hybrid.close",
                AssertUnwindSafe(async { close().await }).catch_unwind(),
            );
            match timeout_at(now + share, job).await {
                Ok(Ok(Ok(()))) => {}
                outcome => failures.push(CleanupFailure::Resource {
                    name,
                    cause: match outcome {
                        Err(_) => "resource close deadline expired".into(),
                        Ok(Err(_)) => "resource close panicked".into(),
                        Ok(Ok(Err(e))) => e,
                        _ => unreachable!(),
                    },
                }),
            }
        }
        failures
    }
}
async fn finish(tasks: &mut JoinSet<Result>, failures: &mut Vec<CleanupFailure>) {
    while let Some(done) = tasks.join_next().await {
        if let Err(e) = done.unwrap_or_else(|e| Err(e.into())) {
            failures.push(CleanupFailure::Task(e));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;

    #[tokio::test]
    async fn using_marks_drain_before_releasing_last_sender() -> Result {
        struct LastHandle(Arc<Health>, Arc<AtomicBool>);
        impl Drop for LastHandle {
            fn drop(&mut self) {
                self.1.store(self.0.draining.load(SeqCst), SeqCst);
            }
        }
        let observed = Arc::new(AtomicBool::new(false));
        Host::using(
            |app| Ok(Arc::new(LastHandle(app.health.clone(), observed.clone()))),
            |handle| async move {
                assert!(!handle.0.draining.load(SeqCst));
                Ok(())
            },
        )
        .await?;
        assert!(observed.load(SeqCst));
        Ok(())
    }
}
