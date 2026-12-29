#![cfg(feature = "tracing")]
use hybrid_host::{Host, Result, Startup};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tracing::{
    span::{Attributes, Id, Record},
    Event, Metadata, Subscriber,
};

struct Application(Arc<AtomicUsize>);
impl Subscriber for Application {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, attrs: &Attributes<'_>) -> Id {
        if attrs.metadata().name() == "hybrid.host" {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, _: &Event<'_>) {}
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}
#[tokio::test]
async fn application_subscriber_stays_installed() -> Result {
    let count = Arc::new(AtomicUsize::new(0));
    let _guard = tracing::subscriber::set_default(Application(count.clone()));
    let (tx, rx) = tokio::sync::oneshot::channel();
    let host = Host::new(|| async { Ok(tx) }).bootstrap(
        async |app: &mut Startup, tx: tokio::sync::oneshot::Sender<()>| {
            app.on_shutdown(|| async { Ok(()) });
            tx.send(()).unwrap();
            Ok(())
        },
    );
    #[cfg(feature = "otlp")]
    let host = host.external_telemetry();
    host.run_until(async { rx.await.unwrap() }).await?;
    assert_eq!(count.load(Ordering::Relaxed), 2);
    assert!(!tracing::info_span!("application").is_disabled());
    Ok(())
}
