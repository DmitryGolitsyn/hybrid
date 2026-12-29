use super::Activity;
use opentelemetry::{
    global,
    metrics::{Counter, Histogram},
    trace::{FutureExt, Status, TraceContextExt, Tracer},
    Context, KeyValue,
};
use std::{future::Future, time::Instant};

#[derive(Clone)]
pub struct Metrics {
    calls: Counter<u64>,
    duration: Histogram<f64>,
}

impl Metrics {
    pub fn new() -> Self {
        let meter = global::meter("hybrid.runtime");
        Self {
            calls: meter.u64_counter("hybrid.calls").build(),
            duration: meter
                .f64_histogram("hybrid.duration")
                .with_unit("s")
                .build(),
        }
    }

    pub async fn observe<T, E>(
        &self,
        activity: Activity,
        work: impl Future<Output = Result<T, E>>,
    ) -> Result<T, E> {
        let name = match activity {
            Activity::Coordinate => "hybrid.coordinate",
            Activity::Task => "hybrid.task",
            Activity::Model => "hybrid.model",
            Activity::Propose => "hybrid.propose",
            Activity::Approve => "hybrid.approve",
            Activity::Cancel => "hybrid.cancel",
            Activity::Resume => "hybrid.resume",
            Activity::Inspect => "hybrid.inspect",
            Activity::Review => "hybrid.review",
            Activity::Poll => "hybrid.poll",
        };
        let start = Instant::now();
        let span = global::tracer("hybrid.runtime").start(name);
        let ctx = Context::current_with_span(span);
        let result = work.with_context(ctx.clone()).await;
        let outcome = if result.is_ok() { "returned" } else { "error" };
        if result.is_err() {
            ctx.span().set_status(Status::error("operation failed"));
        }
        ctx.span()
            .set_attribute(KeyValue::new("hybrid.outcome", outcome));
        ctx.span().end();
        let attrs = [
            KeyValue::new("hybrid.operation", name),
            KeyValue::new("hybrid.outcome", outcome),
        ];
        self.calls.add(1, &attrs);
        self.duration.record(start.elapsed().as_secs_f64(), &attrs);
        result
    }
}
