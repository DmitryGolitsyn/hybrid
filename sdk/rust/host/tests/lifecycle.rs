use hybrid_host::{Host, Resource, Restart, Result, Shutdown, Startup, Worker, WorkerContext};
use std::{
    future::pending,
    num::NonZeroUsize,
    sync::{
        atomic::{AtomicUsize, Ordering::SeqCst},
        Arc,
    },
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::{sleep, timeout, Instant},
};
use tokio_util::sync::CancellationToken;

struct Connection(mpsc::UnboundedSender<u8>, u8);
impl Resource for Connection {
    type Handle = (mpsc::UnboundedSender<u8>, u8);
    async fn open(self) -> Result<Self::Handle> {
        Ok((self.0, self.1))
    }
    async fn close((tx, id): Self::Handle) -> Result {
        tx.send(id)?;
        Ok(())
    }
}
#[tokio::test]
async fn rollback_continues_after_panic_and_close_failure() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let result = Host::new(|| async { Ok(tx) })
        .bootstrap(async |app: &mut Startup, tx: mpsc::UnboundedSender<u8>| {
            app.open(Connection(tx.clone(), 1)).await?;
            app.on_shutdown(|| async { Err("failed".into()) });
            app.open(Connection(tx, 2)).await?;
            panic!("startup panic")
        })
        .run_until(pending())
        .await;
    assert!(result.unwrap_err().to_string().contains("cleanup"));
    assert_eq!(rx.recv().await, Some(2));
    assert_eq!(rx.recv().await, Some(1));
    assert_eq!(rx.recv().await, None);
}
#[tokio::test]
async fn bad_config_never_boots() {
    let called = AtomicUsize::new(0);
    let result = Host::new(|| async { Err::<(), _>("bad config".into()) })
        .bootstrap(async |_: &mut Startup, ()| {
            called.fetch_add(1, SeqCst);
            Ok(())
        })
        .run_until(pending())
        .await;
    assert!(result.is_err());
    assert_eq!(called.load(SeqCst), 0);
}
#[tokio::test(start_paused = true)]
async fn signal_during_bootstrap_rolls_back() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    Host::new(|| async { Ok(tx) })
        .bootstrap(async |app: &mut Startup, tx: mpsc::UnboundedSender<u8>| {
            app.open(Connection(tx, 7)).await?;
            pending().await
        })
        .run_until(sleep(Duration::from_secs(1)))
        .await
        .unwrap();
    assert_eq!(rx.recv().await, Some(7));
}
struct Crashes(Arc<AtomicUsize>);
impl Worker for Crashes {
    async fn run(&self, ctx: WorkerContext) -> Result {
        ctx.ready();
        if self.0.fetch_add(1, SeqCst) == 0 {
            panic!("injected")
        }
        Err("failure".into())
    }
}
#[tokio::test(start_paused = true)]
async fn panic_and_errors_share_restart_budget() {
    let count = Arc::new(AtomicUsize::new(0));
    let before = Instant::now();
    let result = Host::new(|| async { Ok(Crashes(count.clone())) })
        .bootstrap(async |app: &mut Startup, worker: Crashes| {
            app.worker(worker).restart(Restart::exponential());
            Ok(())
        })
        .run_until(pending())
        .await;
    assert!(result.unwrap_err().to_string().contains("critical"));
    assert_eq!(count.load(SeqCst), 4);
    assert!(before.elapsed() >= Duration::from_millis(700));
}
#[tokio::test(start_paused = true)]
async fn optional_exit_keeps_host_alive() {
    let count = Arc::new(AtomicUsize::new(0));
    Host::new(|| async { Ok(Crashes(count.clone())) })
        .bootstrap(async |app: &mut Startup, worker: Crashes| {
            app.worker(worker).optional();
            Ok(())
        })
        .run_until(sleep(Duration::from_secs(1)))
        .await
        .unwrap();
    assert_eq!(count.load(SeqCst), 1);
}
struct Stuck(bool);
impl Worker for Stuck {
    async fn run(&self, ctx: WorkerContext) -> Result {
        if self.0 {
            ctx.ready();
        }
        pending().await
    }
}
#[tokio::test(start_paused = true)]
async fn unresponsive_worker_cannot_starve_cleanup() {
    for started in [false, true] {
        let (tx, rx) = oneshot::channel();
        let now = Instant::now();
        let result = Host::new(|| async { Ok((started, tx)) })
            .bootstrap(
                async |app: &mut Startup, (started, tx): (bool, oneshot::Sender<()>)| {
                    app.worker(Stuck(started));
                    app.on_shutdown(move || async move {
                        tx.send(()).unwrap();
                        Ok(())
                    });
                    app.on_shutdown(pending);
                    Ok(())
                },
            )
            .startup_timeout(Duration::from_secs(1))
            .shutdown(Shutdown::new(Duration::from_secs(2), Duration::from_secs(1)).unwrap())
            .run_until(sleep(Duration::from_secs(2)))
            .await;
        assert!(result.unwrap_err().to_string().contains("drain deadline"));
        rx.await.unwrap();
        assert!(now.elapsed() <= Duration::from_secs(4));
    }
}
struct Producer(mpsc::Sender<u32>, CancellationToken);
impl Worker for Producer {
    async fn run(&self, ctx: WorkerContext) -> Result {
        ctx.ready();
        self.0.send(1).await?;
        self.1.cancel();
        ctx.stopping().await;
        self.0.send(2).await?;
        Ok(())
    }
}
#[tokio::test]
async fn producers_then_pending_jobs_then_resources() {
    let stop = CancellationToken::new();
    let signal = stop.clone();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let host = Host::new(|| async { Ok((stop, tx)) }).bootstrap(
        async |app: &mut Startup, (stop, tx): (CancellationToken, mpsc::UnboundedSender<u32>)| {
            let (queue, inbox) = mpsc::channel(1);
            app.worker(Producer(queue, stop));
            let jobs = tx.clone();
            app.mailbox(inbox, NonZeroUsize::MIN, move |n| {
                let tx = jobs.clone();
                async move {
                    sleep(Duration::from_millis(10)).await;
                    tx.send(n)?;
                    Ok(())
                }
            });
            app.on_shutdown(move || async move {
                tx.send(3)?;
                Ok(())
            });
            Ok(())
        },
    );
    timeout(Duration::from_secs(2), host.run_until(signal.cancelled()))
        .await
        .unwrap()
        .unwrap();
    for n in 1..=3 {
        assert_eq!(rx.recv().await, Some(n));
    }
}
#[tokio::test(start_paused = true)]
async fn invalid_updates_preserve_last_good_snapshot() {
    let version = Arc::new(AtomicUsize::new(0));
    let (tx, rx) = oneshot::channel();
    let host = Host::new(|| async { Ok(tx) }).bootstrap(
        async |app: &mut Startup, tx: oneshot::Sender<hybrid_host::config::Live<usize>>| {
            let version = version.clone();
            let live = app
                .watch(Duration::from_millis(100), move || {
                    let value = version.fetch_add(1, SeqCst);
                    async move {
                        if value == 1 {
                            Err("invalid".into())
                        } else {
                            Ok(value)
                        }
                    }
                })
                .await?;
            assert!(tx.send(live).is_ok());
            Ok(())
        },
    );
    let signal = async {
        let live: hybrid_host::config::Live<usize> = rx.await.unwrap();
        let first = live.snapshot();
        sleep(Duration::from_millis(150)).await;
        assert_eq!(*live.snapshot(), 0);
        sleep(Duration::from_millis(100)).await;
        assert_eq!(*live.snapshot(), 2);
        assert_eq!(*first, 0);
    };
    host.run_until(signal).await.unwrap();
}
