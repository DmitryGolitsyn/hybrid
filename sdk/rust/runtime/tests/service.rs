#![cfg(all(feature = "chat", feature = "service"))]
use axum::{routing::get, Router};
use hybrid_runtime::service::Service;
use std::{num::NonZeroUsize, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    sync::{oneshot, Notify},
    time::timeout,
};

#[tokio::test]
async fn overload_and_drain_leave_probes_responsive() {
    timeout(Duration::from_secs(6), async {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let (begin, end) = (entered.clone(), release.clone());
        let router = Router::new().route(
            "/",
            get(move || async move {
                begin.notify_one();
                end.notified().await;
                "done"
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (stop, rx) = oneshot::channel();
        let host =
            tokio::spawn(
                Service::new(NonZeroUsize::MIN).serve(listener, router, async move {
                    let _ = rx.await;
                }),
            );
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let first = tokio::spawn(client.get(&url).send());
        entered.notified().await;
        let status = |path: &str| {
            let request = client.get(format!("{url}{path}"));
            async move { request.send().await.unwrap().status().as_u16() }
        };
        assert_eq!(status("/").await, 429);
        assert_eq!(status("/readyz").await, 200);
        stop.send(()).unwrap();
        while status("/readyz").await == 200 {
            tokio::task::yield_now().await;
        }
        assert_eq!(status("/livez").await, 200);
        assert_eq!(status("/").await, 503);
        release.notify_one();
        assert_eq!(first.await.unwrap().unwrap().text().await.unwrap(), "done");
        host.await.unwrap().unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn live_policy_never_kills_a_held_slot_or_exceeds_the_hard_cap() {
    use hybrid_runtime::service::Settings;
    use std::{
        num::NonZeroU32,
        sync::atomic::{AtomicUsize, Ordering},
    };
    let limit = Arc::new(AtomicUsize::new(2));
    let source = limit.clone();
    let service = Service::new(NonZeroUsize::new(2).unwrap())
        .settings_from(move || {
            let max_active = NonZeroUsize::new(source.load(Ordering::Acquire));
            async move {
                Ok(Settings {
                    timeout_ms: NonZeroU32::new(12000).unwrap(),
                    max_active,
                })
            }
        })
        .await
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let (begin, end) = (entered.clone(), release.clone());
    let app = Router::new().route("/", get(async || "ok")).route(
        "/hold",
        get(move || async move {
            begin.notify_one();
            end.notified().await;
        }),
    );
    let (stop, rx) = oneshot::channel();
    let host = tokio::spawn(service.serve(listener, app, async move {
        let _ = rx.await;
    }));
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let first = tokio::spawn(client.get(format!("{url}/hold")).send());
    timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();
    let check = || async { client.get(&url).send().await.unwrap().status().as_u16() };
    assert_eq!(check().await, 200);
    for (new_limit, status) in [(1, 429), (3, 429), (2, 200)] {
        limit.store(new_limit, Ordering::Release);
        tokio::time::sleep(Duration::from_millis(1300)).await;
        assert_eq!(check().await, status);
    }
    release.notify_one();
    assert_eq!(first.await.unwrap().unwrap().status(), 200);
    stop.send(()).unwrap();
    host.await.unwrap().unwrap();
}
