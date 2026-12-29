use crate::{BoxTask, Health, Result};
use futures_util::{stream::FuturesUnordered, FutureExt, StreamExt};
use std::{
    collections::VecDeque,
    future::Future,
    num::NonZeroUsize,
    panic::AssertUnwindSafe,
    sync::{
        atomic::{AtomicBool, Ordering::SeqCst},
        Arc,
    },
    time::Duration,
};
use tokio::{
    sync::mpsc,
    time::{sleep, Instant},
};
use tokio_util::sync::CancellationToken;

/// An invocation represents a worker lifetime. Signal readiness after local initialization.
/// Return only on shutdown or failure. Restart reuses this instance.
pub trait Worker: Send + Sync + 'static {
    /// Run one worker lifetime. Signal readiness after initialization and stop taking work on
    /// shutdown.
    fn run(&self, ctx: WorkerContext) -> impl Future<Output = Result> + Send;
}

impl<F, Fut> Worker for F
where
    F: Fn(WorkerContext) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result> + Send,
{
    fn run(&self, ctx: WorkerContext) -> impl Future<Output = Result> + Send {
        self(ctx)
    }
}

#[derive(Debug, thiserror::Error)]
#[error("critical worker {name} exited (attempts: {attempts})")]
/// A critical worker exited without a successful recovery.
pub struct WorkerExit {
    /// Worker name recorded at registration.
    pub name: &'static str,
    /// Number of invocations including the original attempt.
    pub attempts: usize,
    #[source]
    /// Underlying error that ended the worker.
    pub cause: crate::Error,
}

/// Readiness and shutdown signals scoped to one worker invocation.
pub struct WorkerContext {
    ready: Arc<AtomicBool>,
    intake: CancellationToken,
    force: CancellationToken,
}
impl WorkerContext {
    /// Mark this invocation ready after completing initialization.
    pub fn ready(&self) {
        self.ready.store(true, SeqCst);
    }
    /// Wait for the request to stop accepting new jobs and drain work in progress.
    pub async fn stopping(&self) {
        self.intake.cancelled().await
    }
    /// Wait for forced cancellation when the drain period ends.
    pub async fn cancelled(&self) {
        self.force.cancelled().await
    }
    /// Pass a cancel-safe receive operation. Already received jobs can still finish.
    pub async fn next<T>(&self, receive: impl Future<Output = Option<T>>) -> Option<T> {
        tokio::select! {biased; _=self.stopping()=>None, item=receive=>item}
    }
}
#[derive(Clone, Copy, Default)]
/// Supervision policy for repeated worker failures. Restarts reuse the same worker object.
pub struct Restart(Option<Limits>);
#[derive(Clone, Copy)]
struct Limits {
    attempts: NonZeroUsize,
    window: Duration,
    backoff: Duration,
}
impl Restart {
    /// Disable automatic restarts.
    pub fn never() -> Self {
        Self(None)
    }
    /// Use the default bounded exponential delay, starting at 100 ms within a 60-second window.
    pub fn exponential() -> Self {
        Self(Some(Limits {
            attempts: NonZeroUsize::new(3).unwrap(),
            window: Duration::from_secs(60),
            backoff: Duration::from_millis(100),
        }))
    }
    /// Set a restart limit and initial delay. The delay must fit a positive window of at most
    /// one day.
    pub fn bounded(attempts: NonZeroUsize, window: Duration, backoff: Duration) -> Result<Self> {
        if window.is_zero()
            || backoff.is_zero()
            || backoff > window
            || window > Duration::from_secs(86400)
        {
            return Err("invalid restart window".into());
        }
        Ok(Self(Some(Limits {
            attempts,
            window,
            backoff,
        })))
    }
}
/// Options for a registered worker. By default it is critical and has no automatic restart.
pub struct Registration {
    runner: Box<dyn Fn(WorkerContext) -> BoxTask + Send + Sync>,
    pub(crate) critical: bool,
    pub(crate) downstream: bool,
    pub(crate) ready: Arc<AtomicBool>,
    restart: Restart,
    name: &'static str,
}
impl Registration {
    pub(crate) fn new<W: Worker>(worker: W) -> Self {
        let worker = Arc::new(worker);
        Self {
            runner: Box::new(move |ctx| {
                let worker = worker.clone();
                Box::pin(async move { worker.run(ctx).await })
            }),
            critical: true,
            downstream: false,
            ready: Arc::default(),
            restart: Restart::never(),
            name: std::any::type_name::<W>(),
        }
    }
    /// Assign a stable diagnostic label to this worker.
    pub fn named(&mut self, name: &'static str) -> &mut Self {
        self.name = name;
        self
    }
    /// Allow the process to continue if this worker stops.
    pub fn optional(&mut self) -> &mut Self {
        self.critical = false;
        self
    }
    /// Treat an unrecovered worker exit as a process failure.
    pub fn critical(&mut self) -> &mut Self {
        self.critical = true;
        self
    }
    /// Internal consumers must outlive external producers and HTTP requests.
    pub fn downstream(&mut self) -> &mut Self {
        self.downstream = true;
        self
    }
    /// Configure supervision after an unexpected exit. Ensure startup can run more than once.
    pub fn restart(&mut self, policy: Restart) -> &mut Self {
        self.restart = policy;
        self
    }
    pub(crate) async fn supervise(
        self,
        intake: CancellationToken,
        force: CancellationToken,
        health: Arc<Health>,
    ) -> Result {
        let mut history = VecDeque::new();
        let mut attempts = 0usize;
        loop {
            if intake.is_cancelled() {
                return Ok(());
            }
            attempts = attempts.saturating_add(1);
            let ctx = WorkerContext {
                ready: self.ready.clone(),
                intake: intake.clone(),
                force: force.clone(),
            };
            let run = crate::observe(
                "hybrid.worker",
                AssertUnwindSafe(async { (self.runner)(ctx).await }).catch_unwind(),
            );
            let result = tokio::select! {
                biased;
                outcome = run => outcome.unwrap_or_else(|_| Err("worker panicked".into())),
                _ = force.cancelled() => Err("worker cancelled".into()),
            };
            self.ready.store(false, SeqCst);
            if intake.is_cancelled()
                || (self.downstream && health.draining.load(SeqCst) && result.is_ok())
            {
                return result;
            }
            health.failures.fetch_add(1, SeqCst);
            let failure = || {
                if self.critical {
                    Err(WorkerExit {
                        name: self.name,
                        attempts,
                        cause: result.err().unwrap_or_else(|| "unexpected return".into()),
                    }
                    .into())
                } else {
                    Ok(())
                }
            };
            let Some(limits) = self.restart.0 else {
                return failure();
            };
            let now = Instant::now();
            while history
                .front()
                .is_some_and(|t| now.duration_since(*t) >= limits.window)
            {
                history.pop_front();
            }
            if history.len() >= limits.attempts.get() {
                return failure();
            }
            let delay = limits
                .backoff
                .saturating_mul(1 << history.len().min(16))
                .min(limits.window);
            history.push_back(now);
            tokio::select! {biased; _=intake.cancelled()=>return Ok(()),_=sleep(delay)=>{}}
            health.restarts.fetch_add(1, SeqCst);
        }
    }
}

/// A bounded in-process queue, with backpressure on both queue and running jobs.
pub(crate) struct Mailbox<T, F> {
    pub inbox: tokio::sync::Mutex<mpsc::Receiver<T>>,
    pub handler: F,
    pub parallelism: NonZeroUsize,
    pub health: Arc<Health>,
}
impl<T, F, Fut> Worker for Mailbox<T, F>
where
    T: Send + 'static,
    F: Fn(T) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result> + Send + 'static,
{
    async fn run(&self, ctx: WorkerContext) -> Result {
        let mut inbox = self.inbox.lock().await;
        // A job is a child future. Dropping this worker cannot leave a detached
        // handler accessing a resource after its owner's close hook.
        let mut jobs = FuturesUnordered::new();
        let mut draining = false;
        let mut failure = None;
        let mut closed = false;
        ctx.ready();
        while !closed || !jobs.is_empty() {
            tokio::select! {
                biased;
                _ = ctx.stopping(), if !draining => {
                    draining = true;
                    inbox.close();
                }
                Some(done) = jobs.next(), if !jobs.is_empty() => {
                    if let Err(error) = done {
                        // Reject new sends, but let already accepted work settle.
                        ctx.ready.store(false, SeqCst);
                        draining = true;
                        inbox.close();
                        failure.get_or_insert(error);
                    }
                }
                msg = inbox.recv(), if !closed && jobs.len() < self.parallelism.get() => {
                    let Some(msg) = msg else {
                        closed = true;
                        continue;
                    };
                    jobs.push(async move {
                        let job = AssertUnwindSafe(async { (self.handler)(msg).await });
                        let result = crate::observe("hybrid.job",job.catch_unwind()).await;
                        self.health.jobs.fetch_add(1, SeqCst);
                        result.unwrap_or_else(|_| Err("job panicked".into()))
                    });
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }
}
