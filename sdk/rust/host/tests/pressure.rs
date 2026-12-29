use hybrid_host::{Host, Result, Startup, Worker, WorkerContext};
use std::sync::{
    atomic::{AtomicUsize, Ordering::SeqCst},
    Arc,
};
use tokio::{
    sync::mpsc,
    time::{timeout, Duration},
};
use tokio_util::sync::CancellationToken;

const JOBS: usize = 10_000;
const LIMIT: usize = 4;
#[derive(Default)]
struct Counts {
    active: AtomicUsize,
    peak: AtomicUsize,
    delivered: AtomicUsize,
}
struct Feed {
    queue: mpsc::Sender<usize>,
    stop: CancellationToken,
}
impl Worker for Feed {
    async fn run(&self, ctx: WorkerContext) -> Result {
        ctx.ready();
        for n in 0..JOBS {
            self.queue.send(n).await?;
        }
        self.stop.cancel();
        ctx.stopping().await;
        Ok(())
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn saturated_queue_respects_bound_and_drains_every_job() {
    let counts = Arc::new(Counts::default());
    let seen: Arc<Vec<_>> = Arc::new((0..JOBS).map(|_| AtomicUsize::new(0)).collect());
    let stop = CancellationToken::new();
    let signal = stop.clone();
    let observed = counts.clone();
    let records = seen.clone();
    let host = Host::new(|| async { Ok(stop) }).bootstrap(
        async move |app: &mut Startup, stop: CancellationToken| {
            let (queue, items) = mpsc::channel::<usize>(32);
            app.worker(Feed { queue, stop });
            app.mailbox(items, LIMIT.try_into()?, move |n| {
                let metrics = observed.clone();
                let records = records.clone();
                async move {
                    let current = metrics.active.fetch_add(1, SeqCst) + 1;
                    metrics.peak.fetch_max(current, SeqCst);
                    tokio::task::yield_now().await;
                    records[n].fetch_add(1, SeqCst);
                    metrics.delivered.fetch_add(1, SeqCst);
                    metrics.active.fetch_sub(1, SeqCst);
                    Ok(())
                }
            });
            Ok(())
        },
    );
    timeout(Duration::from_secs(15), host.run_until(signal.cancelled()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(counts.active.load(SeqCst), 0);
    assert_eq!(counts.delivered.load(SeqCst), JOBS);
    assert!(counts.peak.load(SeqCst) <= LIMIT);
    assert!(seen.iter().all(|count| count.load(SeqCst) == 1));
}

#[tokio::test]
async fn one_failed_handler_does_not_discard_accepted_siblings() {
    let count = Arc::new(AtomicUsize::new(0));
    let seen = count.clone();
    let host = Host::new(|| async { Ok(()) }).bootstrap(async move |app: &mut Startup, ()| {
        let queue = app.queue(4.try_into()?, move |index: usize| {
            let seen = seen.clone();
            async move {
                if index == 0 {
                    return Err("job failed".into());
                }
                seen.fetch_add(1, SeqCst);
                Ok(())
            }
        })?;
        for index in 0..4 {
            queue.send(index).await?;
        }
        Ok(())
    });
    let outcome = timeout(
        Duration::from_secs(2),
        host.run_until(std::future::pending()),
    )
    .await
    .unwrap();
    assert!(outcome.is_err());
    assert_eq!(count.load(SeqCst), 3);
}
