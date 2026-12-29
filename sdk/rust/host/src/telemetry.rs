//! A bounded nonblocking bridge for the SDK's synchronous end-of-span callback.
//! This provider is process-wide. The host owns asynchronous flush and shutdown.
use crate::{Result, Startup};
use opentelemetry::Context;
use opentelemetry_sdk::{
    error::{OTelSdkError, OTelSdkResult},
    trace::{SdkTracerProvider, Span, SpanData, SpanExporter, SpanProcessor},
};
use std::{
    sync::{
        atomic::{AtomicU64, Ordering::Relaxed},
        Arc,
    },
    time::Duration,
};
use tokio::{sync::mpsc, task::JoinSet, time::timeout};
use tokio_util::sync::CancellationToken;

#[derive(Debug)]
struct Queue {
    tx: mpsc::Sender<SpanData>,
    dropped: Arc<AtomicU64>,
    stop: CancellationToken,
}
impl SpanProcessor for Queue {
    fn on_start(&self, _: &mut Span, _: &Context) {}
    fn on_end(&self, span: SpanData) {
        if span.span_context.is_sampled() && self.tx.try_send(span).is_err() {
            self.dropped.fetch_add(1, Relaxed);
        }
    }
    fn force_flush(&self) -> OTelSdkResult {
        Err(OTelSdkError::InternalFailure(
            "await host shutdown to flush".into(),
        ))
    }
    fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
        self.stop.cancel();
        Ok(())
    }
}
impl Startup {
    /// Install once, before business resources. No collector is required by default.
    pub(crate) fn otlp(&mut self) -> Result {
        let mut exporter = opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .build()?;
        let resource = opentelemetry_sdk::Resource::builder().build();
        exporter.set_resource(&resource);
        let (tx, mut rx) = mpsc::channel(4096);
        let stop = CancellationToken::new();
        let queue = Queue {
            tx,
            stop: stop.clone(),
            dropped: self.health.dropped.clone(),
        };
        let provider = SdkTracerProvider::builder()
            .with_span_processor(queue)
            .build();
        opentelemetry::global::set_text_map_propagator(
            opentelemetry_sdk::propagation::TraceContextPropagator::new(),
        );
        opentelemetry::global::set_tracer_provider(provider.clone());
        let mut tasks = JoinSet::new();
        let failures = self.health.export_errors.clone();
        tasks.spawn(async move {
            let mut draining = false;
            loop {
                let mut batch = Vec::with_capacity(256);
                tokio::select! {biased;
                    _=stop.cancelled(),if !draining=>{rx.close();draining=true;continue;}
                    n=rx.recv_many(&mut batch,256)=>if n==0{break}
                }
                if !draining && batch.len() < 256 {
                    tokio::select! {
                        _=stop.cancelled()=>{rx.close();draining=true;}
                        _=tokio::time::sleep(Duration::from_millis(25))=>{}
                    }
                    while batch.len() < 256 {
                        if let Ok(span) = rx.try_recv() {
                            batch.push(span)
                        } else {
                            break;
                        }
                    }
                }
                if !matches!(
                    timeout(Duration::from_secs(2), exporter.export(batch)).await,
                    Ok(Ok(()))
                ) {
                    failures.fetch_add(1, Relaxed);
                }
            }
        });
        self.on_shutdown(move || async move {
            // Our SDK callback only flips the token. All transport work stays on Tokio.
            provider.shutdown()?;
            if let Some(done) = tasks.join_next().await {
                done?
            }
            Ok(())
        });
        Ok(())
    }
}
