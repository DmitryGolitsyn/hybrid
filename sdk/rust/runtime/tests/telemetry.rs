#![cfg(feature = "telemetry")]
use hybrid_runtime::{Runtime, RuntimeError};
use opentelemetry::{
    global,
    trace::{FutureExt, TraceContextExt, Tracer},
    Context,
};
use opentelemetry_sdk::{
    metrics::{InMemoryMetricExporter, SdkMeterProvider},
    trace::{InMemorySpanExporter, SdkTracerProvider},
};
use std::{collections::BTreeSet, time::Duration};

#[tokio::test]
async fn exports_linked_traces_and_bounded_metrics_without_content() {
    let trace_sink = InMemorySpanExporter::default();
    let metric_sink = InMemoryMetricExporter::default();
    let traces = SdkTracerProvider::builder()
        .with_sampler(opentelemetry_sdk::trace::Sampler::AlwaysOn)
        .with_simple_exporter(trace_sink.clone())
        .build();
    let meters = SdkMeterProvider::builder()
        .with_periodic_exporter(metric_sink.clone())
        .build();
    global::set_tracer_provider(traces.clone());
    global::set_meter_provider(meters.clone());
    let parent = Context::current_with_span(global::tracer("client").start("request"));
    let scope = Runtime::serial().scope(Duration::from_secs(5));
    assert_eq!(
        scope
            .run(async { "private-prompt" })
            .with_context(parent.clone())
            .await
            .unwrap(),
        "private-prompt"
    );
    scope.cancel();
    assert_eq!(scope.run(async { 42 }).await, Err(RuntimeError::Cancelled));
    parent.span().end();
    traces.force_flush().unwrap();
    meters.force_flush().unwrap();
    let spans = trace_sink.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 3);
    assert_eq!(
        spans[0].parent_span_id,
        parent.span().span_context().span_id()
    );
    assert_eq!(spans[0].name, "hybrid.task");
    assert_ne!(spans[0].status, spans[1].status);
    let metrics = metric_sink.get_finished_metrics().unwrap();
    let names = metrics
        .iter()
        .flat_map(|r| r.scope_metrics())
        .flat_map(|s| s.metrics())
        .map(|m| m.name())
        .collect::<BTreeSet<_>>();
    assert_eq!(names, BTreeSet::from(["hybrid.calls", "hybrid.duration"]));
    assert!(!format!("{spans:?}{metrics:?}").contains("private-prompt"));
}
