use futures_util::FutureExt;
#[cfg(feature = "http")]
use hybrid_runtime::service::Lifecycle;
use std::{
    future::Future,
    panic::AssertUnwindSafe,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering::SeqCst},
        Arc, OnceLock,
    },
    time::Duration,
};
use tokio::time::{timeout, Instant};

/// Asynchronous readiness dependency evaluated by the host.
pub trait HealthCheck: Send + Sync + 'static {
    /// Return true when this dependency can support new work.
    fn healthy(&self) -> impl Future<Output = bool> + Send;
}
impl<F, Fut> HealthCheck for F
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = bool> + Send,
{
    async fn healthy(&self) -> bool {
        self().await
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Outcome of one probe evaluation.
pub enum ProbeStatus {
    /// The dependency reported readiness.
    Healthy,
    /// The dependency declined readiness.
    Unhealthy,
    /// The probe did not return within its time budget.
    TimedOut,
    /// The host caught a panic while evaluating the dependency.
    Panicked,
}
#[derive(Clone, Copy, Debug)]
/// Result and duration of the most recent probe evaluation.
pub struct Observation {
    /// Static label supplied at registration.
    pub name: &'static str,
    /// Observed readiness or failure mode.
    pub status: ProbeStatus,
    /// Elapsed time for this evaluation.
    pub elapsed: Duration,
}
#[derive(Clone)]
/// Read-only handle to the latest observation of one named check.
pub struct Probe(tokio::sync::watch::Receiver<Option<Observation>>);
impl Probe {
    /// Return None until a check has completed. Reading does not initiate a check.
    pub fn latest(&self) -> Option<Observation> {
        *self.0.borrow()
    }
}
// Checks are available to worker-only processes via Startup::check.
pub(crate) struct Check {
    name: &'static str,
    run: Box<dyn Fn() -> Pin<Box<dyn Future<Output = bool> + Send>> + Send + Sync>,
    observations: tokio::sync::watch::Sender<Option<Observation>>,
}
pub(crate) fn register(name: &'static str, check: impl HealthCheck) -> (Probe, Check) {
    let check = Arc::new(check);
    let (observations, rx) = tokio::sync::watch::channel(None);
    (
        Probe(rx),
        Check {
            name,
            observations,
            run: Box::new(move || {
                let check = check.clone();
                Box::pin(async move { check.healthy().await })
            }),
        },
    )
}
impl Check {
    pub async fn evaluate(&self) -> bool {
        let start = Instant::now();
        let status = match timeout(
            Duration::from_millis(650),
            AssertUnwindSafe(async { (self.run)().await }).catch_unwind(),
        )
        .await
        {
            Ok(Ok(true)) => ProbeStatus::Healthy,
            Ok(Ok(false)) => ProbeStatus::Unhealthy,
            Ok(Err(_)) => ProbeStatus::Panicked,
            Err(_) => ProbeStatus::TimedOut,
        };
        self.observations.send_replace(Some(Observation {
            name: self.name,
            status,
            elapsed: start.elapsed(),
        }));
        status == ProbeStatus::Healthy
    }
}
pub(crate) struct Health {
    since: Instant,
    pulse: AtomicU64,
    pub booted: AtomicBool,
    pub draining: AtomicBool,
    pub critical: OnceLock<Vec<Arc<AtomicBool>>>,
    pub checks: OnceLock<Vec<Check>>,
    pub failures: AtomicU64,
    pub restarts: AtomicU64,
    pub jobs: AtomicU64,
    pub invalid: AtomicU64,
    pub forced: AtomicU64,
    #[cfg(any(feature = "http", feature = "otlp"))]
    pub dropped: Arc<AtomicU64>,
    #[cfg(any(feature = "http", feature = "otlp"))]
    pub export_errors: Arc<AtomicU64>,
}
impl Health {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            since: Instant::now(),
            pulse: AtomicU64::default(),
            booted: AtomicBool::default(),
            draining: AtomicBool::default(),
            critical: OnceLock::new(),
            checks: OnceLock::new(),
            failures: AtomicU64::default(),
            restarts: AtomicU64::default(),
            jobs: AtomicU64::default(),
            invalid: AtomicU64::default(),
            forced: AtomicU64::default(),
            #[cfg(any(feature = "http", feature = "otlp"))]
            dropped: Arc::default(),
            #[cfg(any(feature = "http", feature = "otlp"))]
            export_errors: Arc::default(),
        })
    }
    pub fn tick(&self) {
        self.pulse.store(self.since.elapsed().as_secs(), SeqCst);
    }
    pub fn workers_ready(&self) -> bool {
        self.critical
            .get()
            .is_some_and(|workers| workers.iter().all(|w| w.load(SeqCst)))
    }
    pub async fn ready(self: Arc<Self>) -> bool {
        if !self.accepting() {
            return false;
        }
        let Some(checks) = self.checks.get() else {
            return false;
        };
        let verified = futures_util::future::join_all(checks.iter().map(Check::evaluate)).await;
        verified.into_iter().all(|ok| ok) && self.accepting()
    }
    fn started(&self) -> bool {
        self.booted.load(SeqCst)
    }
    fn live(&self) -> bool {
        self.draining.load(SeqCst)
            || self
                .since
                .elapsed()
                .as_secs()
                .saturating_sub(self.pulse.load(SeqCst))
                < 5
    }
    fn accepting(&self) -> bool {
        self.started() && !self.draining.load(SeqCst) && self.live() && self.workers_ready()
    }
}
/// A read-only view for application-owned probes, including non-HTTP workers.
#[derive(Clone)]
pub struct Readiness(std::sync::Weak<Health>);
impl Readiness {
    /// Evaluate current readiness. Returns false after the host has been dropped.
    pub async fn ready(&self) -> bool {
        match self.0.upgrade() {
            Some(health) => health.ready().await,
            None => false,
        }
    }
}
impl crate::Startup {
    /// Get a view of process readiness without keeping the process alive.
    pub fn readiness(&self) -> Readiness {
        Readiness(Arc::downgrade(&self.health))
    }
}

#[cfg(feature = "http")]
impl Lifecycle for Health {
    fn started(&self) -> bool {
        Health::started(self)
    }
    fn live(&self) -> bool {
        Health::live(self)
    }
    fn accepting(&self) -> bool {
        Health::accepting(self)
    }
    fn metrics(&self, body: &mut String) {
        use std::fmt::Write;
        for (name, value) in [
            ("worker_failures", &self.failures),
            ("worker_restarts", &self.restarts),
            ("jobs_finished", &self.jobs),
            ("reload_errors", &self.invalid),
            ("forced_stops", &self.forced),
            ("spans_dropped", &self.dropped),
            ("export_errors", &self.export_errors),
        ] {
            let _ = writeln!(
                body,
                "# TYPE hybrid_host_{name} counter\nhybrid_host_{name}_total {}",
                value.load(SeqCst)
            );
        }
        let _ = writeln!(
            body,
            "# TYPE hybrid_host_accepting gauge\nhybrid_host_accepting {}",
            u8::from(self.accepting())
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test(start_paused = true)]
    async fn dependency_outcomes() {
        let (probe, check) = register("database", std::future::pending::<bool>);
        assert!(probe.latest().is_none());
        assert!(!check.evaluate().await);
        let reading = probe.latest().unwrap();
        assert_eq!(
            (reading.name, reading.status),
            ("database", ProbeStatus::TimedOut)
        );
        assert!(reading.elapsed >= Duration::from_millis(650));
        let (probe, check) = register("api", || async { false });
        assert!(!check.evaluate().await);
        assert_eq!(probe.latest().unwrap().status, ProbeStatus::Unhealthy);
        let (probe, check) = register("api", || async { panic!("internal") });
        assert!(!check.evaluate().await);
        assert_eq!(probe.latest().unwrap().status, ProbeStatus::Panicked);
    }
}
