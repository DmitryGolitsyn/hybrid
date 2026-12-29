//! No application HTTP router. A producer and a bounded consumer share process probes.
use hybrid_host::{
    config::{Problems, Sources, Validate},
    Host, Result, Startup, Worker, WorkerContext,
};
use serde::Deserialize;
use std::{num::NonZeroUsize, time::Duration};
use tokio::sync::mpsc;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
    #[serde(default = "capacity")]
    capacity: NonZeroUsize,
}
fn capacity() -> NonZeroUsize {
    NonZeroUsize::new(32).unwrap()
}
impl Validate for Settings {
    fn validate(&self, problems: &mut Problems) {
        problems.require(self.capacity.get() <= 1024, "capacity", "at most 1024");
    }
}
async fn load() -> Result<Settings> {
    Ok(Sources::new().env("ROLLUP_").load().await?)
}

struct Sample(tokio::time::Instant);
struct Sampler(mpsc::Sender<Sample>);
impl Worker for Sampler {
    async fn run(&self, ctx: WorkerContext) -> Result {
        let mut timer = tokio::time::interval(Duration::from_secs(1));
        ctx.ready();
        while let Some(at) = ctx.next(async { Some(timer.tick().await) }).await {
            self.0.send(Sample(at)).await?;
        }
        Ok(())
    }
}
async fn bootstrap(app: &mut Startup, settings: Settings) -> Result {
    let queue = app.queue(settings.capacity, |sample: Sample| async move {
        let _delay = sample.0.elapsed();
        Ok(())
    })?;
    app.worker(Sampler(queue));
    Ok(())
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result {
    Host::new(load)
        .bootstrap(bootstrap)
        .probes("127.0.0.1:9080".parse()?)
        .run()
        .await
}
