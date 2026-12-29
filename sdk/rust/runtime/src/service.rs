//! Optional Axum host. The application owns the listener, signals, resources and exporters.
//! Install providers before constructing Service. Timeout and admission limits reload as one snapshot.
use super::Runtime;
use axum::{
    extract::{Request, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
#[cfg(feature = "telemetry")]
use opentelemetry::{
    global,
    trace::{FutureExt, Status, TraceContextExt, Tracer},
};
use prometheus_client::{
    encoding::text::encode,
    metrics::{
        counter::Counter,
        histogram::{exponential_buckets, Histogram},
    },
    registry::Registry,
};
use serde::Deserialize;
use std::{
    future::{Future, IntoFuture},
    io,
    num::{NonZeroU32, NonZeroUsize},
    path::PathBuf,
    pin::Pin,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    io::AsyncReadExt,
    net::TcpListener,
    sync::{watch, Semaphore},
    time::{sleep, timeout, Instant},
};
use tokio_util::sync::CancellationToken;

type Check = Arc<dyn Fn() -> Pin<Box<dyn Future<Output = bool> + Send>> + Send + Sync>;

/// Live request settings. The process capacity remains a hard ceiling.
#[derive(Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    /// Per-request time budget in milliseconds. Zero is rejected during decoding.
    pub timeout_ms: NonZeroU32,
    /// Optional live concurrency limit, bounded by the fixed process capacity.
    pub max_active: Option<NonZeroUsize>,
}

type Source =
    Arc<dyn Fn() -> Pin<Box<dyn Future<Output = io::Result<Settings>> + Send>> + Send + Sync>;

impl Settings {
    fn validate(self, capacity: usize) -> io::Result<Self> {
        if self.timeout_ms.get() > 300_000 || self.max_active.is_some_and(|v| v.get() > capacity) {
            return Err(io::Error::other(
                "timeout must be 1..=300000 ms and concurrency within process capacity",
            ));
        }
        Ok(self)
    }
}
async fn load(path: PathBuf) -> io::Result<Settings> {
    let mut bytes = Vec::new();
    tokio::fs::File::open(path)
        .await?
        .take(4097)
        .read_to_end(&mut bytes)
        .await?;
    if bytes.len() > 4096 {
        return Err(io::Error::other("settings exceed 4096 bytes"));
    }
    Ok(serde_json::from_slice(&bytes)?)
}

mod admission;
pub use admission::{Admission, AdmissionLayer};

#[cfg(feature = "telemetry")]
struct Parent<'a>(&'a axum::http::HeaderMap);
#[cfg(feature = "telemetry")]
impl opentelemetry::propagation::Extractor for Parent<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        if key != "traceparent" {
            return None;
        }
        self.0.get(key)?.to_str().ok()
    }
    fn keys(&self) -> Vec<&str> {
        self.get("traceparent")
            .map_or_else(Vec::new, |_| vec!["traceparent"])
    }
}

struct Metrics {
    registry: Registry,
    requests: Counter,
    refused: Counter,
    errors: Counter,
    invalid: Counter,
    duration: Histogram,
    total: Histogram,
}
impl Metrics {
    fn new() -> Self {
        let mut registry = Registry::default();
        let requests = Counter::default();
        let refused = Counter::default();
        let errors = Counter::default();
        let invalid = Counter::default();
        let duration = Histogram::new(exponential_buckets(0.001, 2.0, 18));
        registry.register(
            "hybrid_http_requests",
            "Application requests admitted",
            requests.clone(),
        );
        registry.register(
            "hybrid_http_refused",
            "Rejected before admission",
            refused.clone(),
        );
        registry.register(
            "hybrid_http_errors",
            "Server errors including timeouts",
            errors.clone(),
        );
        registry.register(
            "hybrid_config_errors",
            "Failed configuration polls",
            invalid.clone(),
        );
        registry.register(
            "hybrid_http_duration_seconds",
            "Time until response headers",
            duration.clone(),
        );
        let total = Histogram::new(exponential_buckets(0.001, 2.0, 20));
        registry.register(
            "hybrid_http_lifetime_seconds",
            "Admission until response body completes or drops",
            total.clone(),
        );
        Self {
            total,
            registry,
            requests,
            refused,
            errors,
            invalid,
            duration,
        }
    }
}
/// Optional process-wide state. Implementations must only read local snapshots.
pub trait Lifecycle: Send + Sync {
    /// Whether startup has completed.
    fn started(&self) -> bool;
    /// Whether the process should remain alive, independently of admission.
    fn live(&self) -> bool;
    /// Whether the host can currently admit work.
    fn accepting(&self) -> bool;
    /// Append host metrics to the supplied exposition buffer.
    fn metrics(&self, output: &mut String);
}

#[derive(Clone)]
struct Host {
    lifecycle: Option<Arc<dyn Lifecycle>>,
    runtime: Runtime,
    active: Arc<AtomicUsize>,
    capacity: usize,
    draining: CancellationToken,
    force: CancellationToken,
    settings: watch::Sender<Settings>,
    metrics: Arc<Metrics>,
    ready: Check,
}
impl Host {
    fn available(&self) -> bool {
        !self.draining.is_cancelled() && self.lifecycle.as_ref().is_none_or(|l| l.accepting())
    }
    async fn reload(&self, source: Option<Source>) {
        let Some(source) = source else {
            return std::future::pending().await;
        };
        loop {
            sleep(Duration::from_secs(1)).await;
            match timeout(Duration::from_secs(3), source()).await {
                Ok(Ok(value)) if value.validate(self.capacity).is_ok() => {
                    self.settings.send_replace(value);
                }
                _ => {
                    self.metrics.invalid.inc();
                }
            }
        }
    }
}

async fn ready(State(host): State<Host>) -> StatusCode {
    if host.available()
        && timeout(Duration::from_millis(750), (host.ready)())
            .await
            .unwrap_or(false)
        && host.available()
    {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}
async fn metrics(State(host): State<Host>) -> Response {
    let mut body = String::new();
    if encode(&mut body, &host.metrics.registry).is_err() {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    if let Some(lifecycle) = &host.lifecycle {
        if let Some(end) = body.strip_suffix("# EOF\n") {
            body.truncate(end.len());
        }
        lifecycle.metrics(&mut body);
        body.push_str("# EOF\n");
    }
    (
        [(
            header::CONTENT_TYPE,
            "application/openmetrics-text; version=1.0.0; charset=utf-8",
        )],
        body,
    )
        .into_response()
}
/// Optional, bounded HTTP service with an independent probe path.
pub struct Service {
    host: Host,
    source: Option<Source>,
    grace: Duration,
}
impl Service {
    /// Create a service with a hard admission limit and a ten-second drain period.
    pub fn new(max_active: NonZeroUsize) -> Self {
        let capacity = max_active.get().min(Semaphore::MAX_PERMITS);
        Self {
            source: None,
            grace: Duration::from_secs(10),
            host: Host {
                lifecycle: None,
                runtime: Runtime::new(max_active),
                active: Arc::new(AtomicUsize::new(0)),
                capacity,
                draining: CancellationToken::new(),
                force: CancellationToken::new(),
                settings: watch::channel(Settings {
                    timeout_ms: NonZeroU32::new(15000).unwrap(),
                    max_active: None,
                })
                .0,
                metrics: Arc::new(Metrics::new()),
                ready: Arc::new(|| Box::pin(async { true })),
            },
        }
    }
    /// Validate on startup. A bad replacement leaves the last valid snapshot active.
    pub async fn config(self, path: impl Into<PathBuf>) -> io::Result<Self> {
        let path = path.into();
        self.settings_from(move || load(path.clone())).await
    }
    /// Poll an application-owned async source, for example a configuration service.
    /// Invalid updates preserve the last valid snapshot. A bad initial value stops startup.
    pub async fn settings_from<F: Future<Output = io::Result<Settings>> + Send + 'static>(
        mut self,
        source: impl Fn() -> F + Send + Sync + 'static,
    ) -> io::Result<Self> {
        let initial = timeout(Duration::from_secs(3), source())
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "settings unavailable"))??
            .validate(self.host.capacity)?;
        self.host.settings.send_replace(initial);
        self.source = Some(Arc::new(move || Box::pin(source())));
        Ok(self)
    }
    /// Standard process lifecycle. Embedded applications can still use serve with their own signal.
    pub async fn run(self, listener: TcpListener, app: Router) -> io::Result<()> {
        #[cfg(unix)]
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        self.serve(listener, app, async move {
            #[cfg(unix)]
            tokio::select! { _=term.recv()=>(), _=tokio::signal::ctrl_c()=>() }
            #[cfg(not(unix))]
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
    }
    /// Set how long to allow active requests to drain during shutdown.
    pub fn grace(mut self, grace: Duration) -> Self {
        self.grace = grace;
        self
    }
    /// Replace the application readiness predicate. Use Self::also_ready_when to require both
    /// checks.
    pub fn ready_when<F: Future<Output = bool> + Send + 'static>(
        mut self,
        check: impl Fn() -> F + Send + Sync + 'static,
    ) -> Self {
        self.host.ready = Arc::new(move || Box::pin(check()));
        self
    }
    /// Compose an additional required check without discarding the application check.
    pub fn also_ready_when<F: Future<Output = bool> + Send + 'static>(
        self,
        check: impl Fn() -> F + Send + Sync + 'static,
    ) -> Self {
        let previous = self.host.ready.clone();
        self.ready_when(move || {
            let old = previous();
            let new = check();
            async move { old.await && new.await }
        })
    }
    /// Share admission and probes with a process supervisor.
    pub fn lifecycle(mut self, state: Arc<dyn Lifecycle>, force: CancellationToken) -> Self {
        self.host.lifecycle = Some(state);
        self.host.force = force;
        self
    }
    /// Attach admission, deadlines and Scope to an existing Axum router.
    /// Mount probes outside the layer. The caller owns signals and reload.
    pub fn layer(&self) -> AdmissionLayer {
        AdmissionLayer(self.host.clone())
    }
    /// Drive live settings when using layer() on an application-owned server.
    /// Drop this future when the server stops.
    pub async fn reload(&self) {
        self.host.reload(self.source.clone()).await
    }
    /// Route set for a management listener, including worker-only applications.
    pub fn probes(&self) -> Router {
        async fn live(State(host): State<Host>) -> StatusCode {
            status(host.lifecycle.as_ref().is_none_or(|l| l.live()))
        }
        async fn startup(State(host): State<Host>) -> StatusCode {
            status(host.lifecycle.as_ref().is_none_or(|l| l.started()))
        }
        fn status(ok: bool) -> StatusCode {
            if ok {
                StatusCode::OK
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            }
        }
        Router::new()
            .route("/livez", get(live))
            .route("/startupz", get(startup))
            .route("/readyz", get(ready))
            .route("/metrics", get(metrics))
            .with_state(self.host.clone())
    }
    /// On shutdown stop admitting work, then drain in-flight requests up to grace.
    pub async fn serve(
        self,
        listener: TcpListener,
        app: Router,
        shutdown: impl Future<Output = ()> + Send,
    ) -> io::Result<()> {
        let probes = self.probes();
        let router = app.layer(self.layer()).merge(probes);
        let host = self.host;
        let stop = CancellationToken::new();
        let server = axum::serve(listener, router)
            .with_graceful_shutdown(stop.clone().cancelled_owned())
            .into_future();
        tokio::pin!(server);
        tokio::select! {
            result=&mut server=>return result,
            _=host.reload(self.source)=>unreachable!(),
            _=shutdown=>host.draining.cancel(),
        }
        // Keep readiness observable briefly while refusing new application traffic.
        tokio::select! {
            result = &mut server => return result,
            _ = sleep(Duration::from_millis(300)) => (),
        }
        stop.cancel();
        match timeout(self.grace, &mut server).await {
            Ok(result) => result,
            Err(_) => {
                host.force.cancel();
                timeout(Duration::from_secs(1), server)
                    .await
                    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "drain expired"))?
            }
        }
    }
}

impl Service {
    /// Bind once, install the standard probes and handle process signals.
    pub async fn listen(self, address: std::net::SocketAddr, routes: Router) -> io::Result<()> {
        self.run(TcpListener::bind(address).await?, routes).await
    }
}

#[cfg(feature = "provider")]
impl crate::provider::TextStream {
    /// Preview protocol. Only a terminal "done" confirms a complete response.
    /// On "failed" or disconnect without "done", discard previews. For custom
    /// framing or usage metadata, consume the stream and call finish instead.
    pub fn into_sse(self) -> impl IntoResponse {
        use axum::response::sse::{Event, Sse};
        use futures_util::stream;
        let events = stream::unfold(Some(self), |next| async move {
            let mut output = next?;
            let (event, rest) = match output.next().await {
                Ok(Some(text)) => (Event::default().event("delta").data(text), Some(output)),
                Ok(None) => (Event::default().event("done").data("complete"), None),
                Err(_) => (Event::default().event("failed").data("incomplete"), None),
            };
            Some((Ok::<_, std::convert::Infallible>(event), rest))
        });
        Sse::new(events)
    }
}
