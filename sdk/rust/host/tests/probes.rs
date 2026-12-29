use hybrid_host::{Host, Restart, Result, Startup, Worker, WorkerContext};
use std::{
    net::SocketAddr,
    sync::{
        atomic::{AtomicBool, Ordering::SeqCst},
        Arc,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Notify,
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;

async fn get(address: SocketAddr, path: &str) -> String {
    let mut socket = TcpStream::connect(address).await.unwrap();
    socket
        .write_all(
            format!("GET /{path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let mut result = String::new();
    socket.read_to_string(&mut result).await.unwrap();
    result
}
async fn expect(address: SocketAddr, path: &str, status: u16) {
    let result = get(address, path).await;
    assert!(
        result.starts_with(&format!("HTTP/1.1 {status} ")),
        "{path} {result}"
    );
}
struct Indexer {
    first: AtomicBool,
    crash: Arc<Notify>,
    recovering: Arc<Notify>,
    resume: Arc<Notify>,
}
impl Worker for Indexer {
    async fn run(&self, ctx: WorkerContext) -> Result {
        if self.first.swap(false, SeqCst) {
            ctx.ready();
            self.crash.notified().await;
            return Err("unavailable".into());
        }
        self.recovering.notify_one();
        self.resume.notified().await;
        ctx.ready();
        ctx.stopping().await;
        Ok(())
    }
}
#[tokio::test]
async fn standalone_probes_follow_boot_dependencies_worker_restart_and_drain() {
    let address = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap();
    let crash = Arc::new(Notify::new());
    let recovering = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let worker = Indexer {
        first: AtomicBool::new(true),
        crash: crash.clone(),
        recovering: recovering.clone(),
        resume: resume.clone(),
    };
    let healthy = Arc::new(AtomicBool::new(true));
    let dependency = healthy.clone();
    let loading = Notify::new();
    let loaded = Notify::new();
    let stop = CancellationToken::new();
    let (observed, reading) = tokio::sync::oneshot::channel();
    let host = Host::new(|| async {
        loading.notify_one();
        loaded.notified().await;
        Ok(worker)
    })
    .bootstrap(async move |app: &mut Startup, indexer: Indexer| {
        app.worker(indexer).restart(Restart::exponential());
        let probe = app.check("inventory-db", move || {
            std::future::ready(dependency.load(SeqCst))
        });
        assert!(observed.send(probe).is_ok());
        Ok(())
    })
    .probes(address);
    let inspect = async {
        loading.notified().await;
        expect(address, "startupz", 503).await;
        expect(address, "readyz", 503).await;
        expect(address, "livez", 200).await;
        loaded.notify_one();
        while !get(address, "startupz").await.starts_with("HTTP/1.1 200") {
            sleep(Duration::from_millis(1)).await
        }
        expect(address, "readyz", 200).await;
        let probe = reading.await.unwrap();
        assert_eq!(
            probe.latest().unwrap().status,
            hybrid_host::ProbeStatus::Healthy
        );
        healthy.store(false, SeqCst);
        expect(address, "readyz", 503).await;
        assert_eq!(
            probe.latest().unwrap().status,
            hybrid_host::ProbeStatus::Unhealthy
        );
        assert!(!get(address, "readyz").await.contains("inventory-db"));
        expect(address, "livez", 200).await;
        healthy.store(true, SeqCst);
        crash.notify_one();
        recovering.notified().await;
        expect(address, "readyz", 503).await;
        expect(address, "startupz", 200).await;
        resume.notify_one();
        while !get(address, "readyz").await.starts_with("HTTP/1.1 200") {
            sleep(Duration::from_millis(1)).await
        }
        let metrics = get(address, "metrics").await;
        assert!(metrics.contains("hybrid_host_worker_restarts_total 1"));
        assert_eq!(metrics.matches("# EOF").count(), 1);
        stop.cancel();
    };
    timeout(Duration::from_secs(5), async {
        let (result, ()) = tokio::join!(host.run_until(stop.cancelled()), inspect);
        result.unwrap()
    })
    .await
    .unwrap();
}
