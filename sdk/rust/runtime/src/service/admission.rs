//! The request belongs to the response body until EOF, error or disconnect.
use super::*;
use crate::{RuntimeError, Scope};
use axum::body::{Body, Bytes};
use futures_util::future::BoxFuture;
use http_body::{Body as _, Frame, SizeHint};
use std::{
    convert::Infallible,
    task::{Context, Poll},
};
use tower::{Layer, Service as TowerService};

#[derive(Clone)]
/// Tower layer that installs the policy's admission and request scope on an existing service.
pub struct AdmissionLayer(pub(super) Host);

impl<S> Layer<S> for AdmissionLayer {
    type Service = Admission<S>;
    fn layer(&self, inner: S) -> Admission<S> {
        Admission {
            host: self.0.clone(),
            inner,
        }
    }
}

#[derive(Clone)]
/// A service wrapped by the admission layer. The permit follows the response body.
pub struct Admission<S> {
    host: Host,
    inner: S,
}
impl<S> TowerService<Request> for Admission<S>
where
    S: TowerService<Request, Response = Response, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send + 'static,
{
    type Response = Response;
    type Error = Infallible;
    type Future = BoxFuture<'static, Result<Response, Infallible>>;
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        self.inner.poll_ready(cx)
    }
    fn call(&mut self, request: Request) -> Self::Future {
        // Use the instance that actually received poll_ready.
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        let host = self.host.clone();
        Box::pin(async move { Ok(admit(host, request, move |r| inner.call(r)).await) })
    }
}
struct Slot(Arc<AtomicUsize>);
impl Drop for Slot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

struct Lease {
    _slot: Slot,
    scope: Scope,
    metrics: Arc<Metrics>,
    start: Instant,
    #[cfg(feature = "telemetry")]
    context: opentelemetry::Context,
    #[cfg(feature = "tracing")]
    span: tracing::Span,
    failed: bool,
}
impl Lease {
    fn fail(&mut self) {
        if !self.failed {
            self.failed = true;
            self.metrics.errors.inc();
            #[cfg(feature = "telemetry")]
            self.context
                .span()
                .set_status(Status::error("request failed"));
        }
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        self.scope.cancel();
        #[cfg(feature = "telemetry")]
        self.context.span().end();
        self.metrics
            .total
            .observe(self.start.elapsed().as_secs_f64());
    }
}

async fn admit<F: Future<Output = Result<Response, Infallible>>>(
    host: Host,
    mut request: Request,
    next: impl FnOnce(Request) -> F,
) -> Response {
    let policy = *host.settings.borrow();
    let limit = policy.max_active.map_or(host.capacity, NonZeroUsize::get);
    #[allow(deprecated, reason = "Rust 1.85 lacks AtomicUsize::try_update")]
    let slot_claim = host
        .active
        .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
            (n < limit).then(|| n + 1)
        });
    if slot_claim.is_err() {
        host.metrics.refused.inc();
        return if host.available() {
            StatusCode::TOO_MANY_REQUESTS
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        }
        .into_response();
    }
    let slot = Slot(host.active.clone());
    if !host.available() {
        host.metrics.refused.inc();
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    host.metrics.requests.inc();
    let start = Instant::now();
    let mut scope = host
        .runtime
        .scope(Duration::from_millis(policy.timeout_ms.get().into()));
    scope.cancel = host.force.child_token();
    request.extensions_mut().insert(scope.clone());
    #[cfg(feature = "telemetry")]
    let parent = global::get_text_map_propagator(|propagator| {
        propagator.extract(&Parent(request.headers()))
    });
    #[cfg(feature = "telemetry")]
    let span = global::tracer("hybrid.service").start_with_context("hybrid.request", &parent);
    let mut lease = Lease {
        _slot: slot,
        scope: scope.clone(),
        metrics: host.metrics,
        start,
        #[cfg(feature = "telemetry")]
        context: parent.with_span(span),
        #[cfg(feature = "tracing")]
        span: tracing::info_span!("hybrid.request", method=%request.method()),
        failed: false,
    };
    let work = async move { next(request).await };
    #[cfg(feature = "telemetry")]
    let work = work.with_context(lease.context.clone());
    #[cfg(feature = "tracing")]
    let work = tracing::Instrument::instrument(work, lease.span.clone());
    let response = tokio::select! {biased;
        cause=scope.ended()=>match cause {
            RuntimeError::Deadline=>StatusCode::GATEWAY_TIMEOUT,
            _=>StatusCode::SERVICE_UNAVAILABLE,
        }.into_response(),
        Ok(value)=work=>match scope.remaining() {
            Ok(_)=>value,
            Err(RuntimeError::Deadline)=>StatusCode::GATEWAY_TIMEOUT.into_response(),
            Err(_)=>StatusCode::SERVICE_UNAVAILABLE.into_response(),
        },
    };
    lease
        .metrics
        .duration
        .observe(start.elapsed().as_secs_f64());
    if response.status().is_server_error() {
        lease.fail();
    }
    if response.body().is_end_stream() || scope.remaining().is_err() {
        return response;
    }
    response.map(|body| {
        Body::new(ScopedBody {
            inner: body,
            end: Box::pin(async move { scope.ended().await }),
            lease: Some(lease),
        })
    })
}

struct ScopedBody {
    inner: Body,
    end: BoxFuture<'static, RuntimeError>,
    lease: Option<Lease>,
}
impl http_body::Body for ScopedBody {
    type Data = Bytes;
    type Error = axum::Error;
    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let this = self.get_mut();
        let Some(lease) = this.lease.as_mut() else {
            return Poll::Ready(None);
        };
        let frame = if let Poll::Ready(cause) = this.end.as_mut().poll(cx) {
            Some(Err(axum::Error::new(cause)))
        } else {
            #[cfg(feature = "telemetry")]
            let _context = lease.context.clone().attach();
            #[cfg(feature = "tracing")]
            let _span = lease.span.enter();
            std::task::ready!(Pin::new(&mut this.inner).poll_frame(cx))
        };
        if matches!(frame, Some(Err(_))) {
            lease.fail();
        }
        if !matches!(frame, Some(Ok(_))) || this.inner.is_end_stream() {
            this.inner = Body::empty();
            this.lease.take();
        }
        Poll::Ready(frame)
    }
    fn is_end_stream(&self) -> bool {
        self.lease.is_none() || self.inner.is_end_stream()
    }
    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}
