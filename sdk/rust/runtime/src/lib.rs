//! Shared admission, absolute deadlines and cancellation for native Tokio futures.
//! No executor is created here. Do not block a Tokio thread inside a callback.
#![cfg_attr(feature = "tokio", doc = include_str!("../README.md"))]
#![forbid(unsafe_code)]
#![deny(missing_docs)]
pub mod protocol;

#[cfg(feature = "tokio")]
pub mod coordination;
#[cfg(feature = "tokio")]
mod task;
#[cfg(feature = "tokio")]
use crate::protocol::{
    model::{Budget, ReadStop, Response, Session, Tokens, Turn},
    Event, Intent, Outcome, Proposal, Run, RunError,
};
#[cfg(feature = "tokio")]
use std::{future::Future, num::NonZeroUsize, sync::Arc, time::Duration};
#[cfg(feature = "tokio")]
pub use task::{Decision, Task};
#[cfg(feature = "tokio")]
use tokio::{
    sync::Semaphore,
    time::{sleep_until, Instant},
};
#[cfg(feature = "tokio")]
use tokio_util::sync::CancellationToken;

#[cfg(feature = "tokio")]
/// Deliberately closed vocabulary for span names and metric attributes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Activity {
    /// Run a local task or enter a component.
    Task,
    /// Schedule roles under the coordination policy.
    Coordinate,
    /// Invoke a model provider.
    Model,
    /// Persist a proposed command.
    Propose,
    /// Record explicit consent for a proposal.
    Approve,
    /// Request cancellation of an operation.
    Cancel,
    /// Continue delivery or reconcile a receipt.
    Resume,
    /// Read state without dispatching an effect.
    Inspect,
    /// Handle a decision requiring operator review.
    Review,
    /// Check for work that is due.
    Poll,
}

#[cfg(feature = "tokio")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
/// Failure to drive work. A domain stop is represented separately by crate::protocol::Outcome.
pub enum RuntimeError {
    /// The scope or its parent was cancelled. A remote effect may already have occurred.
    Cancelled,
    /// The absolute deadline elapsed. Reconcile outstanding effects before retrying.
    Deadline,
    /// No admission permit was available. Apply backpressure at the caller.
    Busy,
    /// The deterministic run rejected a protocol transition. Inspect the source error.
    Protocol(RunError),
}
#[cfg(feature = "tokio")]
impl std::fmt::Display for RuntimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            RuntimeError::Cancelled => "operation cancelled",
            RuntimeError::Deadline => "deadline reached",
            RuntimeError::Busy => "runtime at capacity",
            RuntimeError::Protocol(error) => return error.fmt(f),
        })
    }
}
#[cfg(feature = "tokio")]
impl std::error::Error for RuntimeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Protocol(error) => Some(error),
            _ => None,
        }
    }
}

#[cfg(feature = "tokio")]
/// Shared admission pool. This type does not start threads or create a Tokio executor.
/// Install OpenTelemetry providers before creating the pool when using telemetry.
#[derive(Clone)]
pub struct Runtime {
    seats: Arc<Semaphore>,
    #[cfg(feature = "telemetry")]
    metrics: telemetry::Metrics,
}
#[cfg(feature = "tokio")]
impl Runtime {
    /// A single active call. Clone the runtime to share this limit across workers.
    pub fn serial() -> Self {
        Self::new(NonZeroUsize::MIN)
    }
    /// Share a runtime across tasks for one resource pool. Excess work fails immediately.
    pub fn new(max_active: NonZeroUsize) -> Self {
        Self {
            #[cfg(feature = "telemetry")]
            metrics: telemetry::Metrics::new(),
            seats: Arc::new(Semaphore::new(max_active.get().min(Semaphore::MAX_PERMITS))),
        }
    }
    /// Create one scope for the entire workflow. Cloning it never extends the deadline.
    pub fn scope(&self, timeout: Duration) -> Scope {
        let now = Instant::now();
        Scope {
            runtime: self.clone(),
            deadline: now.checked_add(timeout).unwrap_or(now),
            cancel: CancellationToken::new(),
        }
    }
}
/// A deadline and cancellation signal shared by every clone. A new scope starts a new clock.
#[cfg(feature = "tokio")]
#[derive(Clone)]
pub struct Scope {
    runtime: Runtime,
    deadline: Instant,
    cancel: CancellationToken,
}
#[cfg(feature = "tokio")]
impl Scope {
    /// Stop waiting for the workflow. Already committed operations remain committed.
    pub fn cancel(&self) {
        self.cancel.cancel()
    }
    /// Remaining wall-clock allowance, measured with the monotonic Tokio clock.
    pub fn remaining(&self) -> Result<Duration, RuntimeError> {
        if self.cancel.is_cancelled() {
            return Err(RuntimeError::Cancelled);
        }
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            Err(RuntimeError::Deadline)
        } else {
            Ok(remaining)
        }
    }
    /// Wait for cancellation or expiration without acquiring another admission permit.
    pub async fn ended(&self) -> RuntimeError {
        tokio::select! { biased;
            _ = self.cancel.cancelled()=> RuntimeError::Cancelled,
            _ = tokio::time::sleep_until(self.deadline)=> RuntimeError::Deadline,
        }
    }
    /// Execute a cooperative, cancellation-safe task under this scope.
    /// Each run acquires a permit. Do not wrap another admitted call in run.
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), hybrid_runtime::RuntimeError> {
    /// use hybrid_runtime::{Runtime, RuntimeError};
    /// use std::time::Duration;
    /// let scope = Runtime::serial().scope(Duration::from_secs(2));
    /// assert_eq!(scope.run(async { 42 }).await?, 42);
    /// scope.cancel();
    /// assert_eq!(scope.run(async {}).await, Err(RuntimeError::Cancelled));
    /// # Ok(()) }
    /// ```
    pub async fn run<T>(&self, work: impl Future<Output = T>) -> Result<T, RuntimeError> {
        self.attempt(Activity::Task, async { Ok(work.await) }).await
    }
    /// One permit per active future. Dropping the caller releases capacity.
    /// Caller cancellation cannot undo an effect already committed by a remote system.
    pub async fn attempt<T, E: From<RuntimeError>>(
        &self,
        activity: Activity,
        work: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        let admitted = async {
            self.remaining()?;
            let _seat = self
                .runtime
                .seats
                .try_acquire()
                .map_err(|_| RuntimeError::Busy)?;
            tokio::select! {
                biased;
                _=self.cancel.cancelled()=>Err(RuntimeError::Cancelled.into()),
                _=sleep_until(self.deadline)=>Err(RuntimeError::Deadline.into()),
                value=work=>{self.remaining()?;value}
            }
        };
        #[cfg(feature = "tracing")]
        let admitted = tracing::Instrument::instrument(
            admitted,
            tracing::info_span!("hybrid.operation", ?activity),
        );
        #[cfg(feature = "telemetry")]
        {
            self.runtime.metrics.observe(activity, admitted).await
        }
        #[cfg(not(feature = "telemetry"))]
        {
            let _ = activity;
            admitted.await
        }
    }
    async fn observe_read<O>(
        &self,
        work: impl Future<Output = Result<O, ReadStop>>,
    ) -> Result<O, ReadStop> {
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => Err(ReadStop::Cancelled),
            _ = sleep_until(self.deadline) => Err(ReadStop::Deadline),
            result = work => match self.remaining() {
                Ok(_) => result,
                Err(RuntimeError::Cancelled) => Err(ReadStop::Cancelled),
                Err(_) => Err(ReadStop::Deadline),
            }
        }
    }

    /// Drive pure decisions with asynchronous reads under one permit.
    /// A read may return a typed Result as its observation.
    pub async fn execute<A: Clone + Eq, O: Clone + Eq, T: Clone + Eq, R: Future<Output = O>>(
        &self,
        run: &mut Run<A, O, T>,
        mut rules: impl FnMut(&[(A, O)]) -> Proposal<A, T>,
        mut read: impl FnMut(A) -> R,
    ) -> Result<Outcome<T>, RuntimeError> {
        let result = self
            .attempt(Activity::Task, async {
                while !run.outcome().is_terminal() {
                    self.remaining()?;
                    if matches!(run.outcome(), Outcome::Waiting) {
                        return Err(RuntimeError::Protocol(RunError::UnexpectedEvent));
                    }
                    let proposal = rules(run.observations());
                    let receipt = run
                        .step(Event::Propose(proposal))
                        .map_err(RuntimeError::Protocol)?;
                    if let Some(Intent::Read(key)) = receipt.intent {
                        self.remaining()?;
                        let value = read(key).await;
                        self.remaining()?;
                        let _ack = run
                            .step(Event::Observed {
                                request: receipt.revision,
                                value,
                            })
                            .map_err(RuntimeError::Protocol)?;
                    }
                    // Pure rules and immediately ready reads may otherwise monopolize a worker.
                    if !run.outcome().is_terminal() {
                        tokio::task::yield_now().await;
                    }
                }
                Ok(run.outcome().clone())
            })
            .await;
        if !run.outcome().is_terminal() {
            let event = match result {
                Err(RuntimeError::Cancelled) => Some(Event::Cancel),
                Err(RuntimeError::Deadline) => Some(Event::Deadline),
                _ => None,
            };
            if let Some(stop) = event {
                let _ack = run.step(stop).map_err(RuntimeError::Protocol)?;
            }
        }
        result
    }

    /// Stop a late provider, settle its reservation as held, and keep the typed history.
    /// An already cancelled/expired scope never consumes a model attempt.
    /// In-flight cancellation produces a recorded Response::Deadline, not a retry.
    /// The provider must be cooperative. The reader accesses a local snapshot only.
    pub async fn consult<A: Clone + Eq, O: Clone + Eq, T: Clone + Eq>(
        &self,
        run: &mut Run<A, O, T>,
        budget: Budget,
        mut provider: impl AsyncFnMut(&[(A, O)], Tokens, Duration) -> Response<A, T>,
        read: impl FnMut(A) -> O,
    ) -> Result<Vec<Turn<A, O, T>>, RuntimeError> {
        self.model_phase(async {
            Session::new(run, budget)
                .consult_async(
                    async |facts, limit, timeout| {
                        let bound = self.remaining().unwrap_or_default().min(timeout);
                        self.deadlined(provider(facts, limit, bound), bound).await
                    },
                    read,
                )
                .await
        })
        .await
    }

    async fn deadlined<A, T>(
        &self,
        call: impl Future<Output = Response<A, T>>,
        bound: Duration,
    ) -> Response<A, T> {
        let cutoff = Instant::now()
            .checked_add(bound)
            .unwrap_or(self.deadline)
            .min(self.deadline);
        if self.remaining().is_err() || bound.is_zero() {
            return Response::Deadline;
        }
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => Response::Deadline,
            _ = sleep_until(cutoff) => Response::Deadline,
            response = call => {
                if self.remaining().is_err() || Instant::now() >= cutoff {Response::Deadline} else {response}
            }
        }
    }

    /// Delegate a phase with async evidence reads. A timed-out read is recorded
    /// alongside its model settlement and can be replayed without I/O.
    pub async fn consult_io<
        A: Clone + Eq,
        O: Clone + Eq,
        T: Clone + Eq,
        P: Future<Output = Response<A, T>>,
        R: Future<Output = Result<O, ReadStop>>,
    >(
        &self,
        run: &mut Run<A, O, T>,
        budget: Budget,
        mut provider: impl FnMut(&[(A, O)], Tokens, Duration) -> P,
        mut read: impl FnMut(A) -> R,
    ) -> Result<Vec<Turn<A, O, T>>, RuntimeError> {
        self.model_phase(async {
            Session::new(run, budget)
                .consult_io(
                    |facts, limit, timeout| {
                        let bound = self.remaining().unwrap_or_default().min(timeout);
                        self.deadlined(provider(facts, limit, bound), bound)
                    },
                    |action| self.observe_read(read(action)),
                )
                .await
        })
        .await
    }

    async fn model_phase<V>(
        &self,
        session: impl Future<Output = Result<V, RunError>>,
    ) -> Result<V, RuntimeError> {
        let work = async {
            self.remaining()?;
            let _seat = self
                .runtime
                .seats
                .try_acquire()
                .map_err(|_| RuntimeError::Busy)?;
            session.await.map_err(RuntimeError::Protocol)
        };
        #[cfg(feature = "tracing")]
        let work = tracing::Instrument::instrument(work, tracing::info_span!("hybrid.model"));
        #[cfg(feature = "telemetry")]
        {
            self.runtime.metrics.observe(Activity::Model, work).await
        }
        #[cfg(not(feature = "telemetry"))]
        {
            work.await
        }
    }
}
#[cfg(feature = "telemetry")]
mod telemetry;

#[cfg(feature = "chat")]
pub mod chat;

#[cfg(feature = "http")]
pub mod service;

#[cfg(feature = "provider")]
mod agent;
#[cfg(feature = "tokio")]
mod component;
#[cfg(feature = "tokio")]
mod events;
#[cfg(feature = "provider")]
pub use agent::provider;
#[cfg(feature = "provider")]
pub use agent::{Advised, Agent, DecisionSource, Model, Resolution, Tool};
#[cfg(feature = "tokio")]
pub use component::{Component, Error, Limit, Policy, Team};
#[cfg(feature = "tokio")]
pub use events::{App, Flow, Subscriber};

#[cfg(feature = "tokio")]
/// The usual application surface. Existing protocols remain available at the crate root.
pub mod prelude {
    #[cfg(feature = "http")]
    pub use crate::service::Service;
    #[cfg(feature = "provider")]
    pub use crate::{tool, Agent, Model, Tool};
    pub use crate::{App, Component, Error, Flow, Policy, Scope, Team};
}
