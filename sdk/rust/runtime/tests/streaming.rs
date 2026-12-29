#![cfg(all(feature = "provider", feature = "http"))]
use axum::{
    body::{to_bytes, Body},
    http::{Request as HttpRequest, StatusCode},
    routing::get,
    Extension, Router,
};
use futures_util::{stream, TryStreamExt};
use hybrid_runtime::{
    provider::{Finish, Metadata, Output, Provider, Request},
    service::{Service, Settings},
    Error, Model, Scope,
};
use std::{io, num::NonZeroUsize};
use tower::ServiceExt;
struct Local(Finish);
impl Provider for Local {
    async fn generate(&self, _: Request, out: &mut Output) -> Result<Metadata, Error> {
        for _ in 0..12 {
            out.push("ok").await?;
        }
        Ok(Metadata {
            finish: self.0,
            usage: None,
        })
    }
}
async fn scoped(Extension(scope): Extension<Scope>) -> Body {
    Body::from_stream(
        Model::from_provider(Local(Finish::Stop))
            .stream_within(&scope, "q")
            .await
            .unwrap(),
    )
}
async fn send(app: &Router, path: &str) -> axum::response::Response {
    app.clone()
        .oneshot(HttpRequest::get(path).body(Body::empty()).unwrap())
        .await
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn external_router_holds_capacity_until_eof_drop_failure_or_timeout() {
    let service = Service::new(NonZeroUsize::MIN)
        .settings_from(|| async {
            Ok(Settings {
                timeout_ms: 100.try_into().unwrap(),
                max_active: None,
            })
        })
        .await
        .unwrap();
    let app = Router::new()
        .route("/", get(scoped))
        .route(
            "/error",
            get(|| async {
                Body::from_stream(stream::once(async {
                    Err::<String, _>(io::Error::other("broken"))
                }))
            }),
        )
        .route(
            "/pending",
            get(|| async { Body::from_stream(stream::pending::<io::Result<String>>()) }),
        )
        .layer(service.layer())
        .merge(service.probes());
    let first = send(&app, "/").await;
    assert_eq!(
        send(&app, "/").await.status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    assert_eq!(send(&app, "/readyz").await.status(), StatusCode::OK);
    let bytes = to_bytes(first.into_body(), 1024).await.unwrap();
    assert_eq!(bytes, "ok".repeat(12));
    let pending = send(&app, "/pending").await;
    assert_eq!(pending.status(), StatusCode::OK);
    drop(pending);
    for path in ["/error", "/pending"] {
        let response = send(&app, path).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(to_bytes(response.into_body(), 1024).await.is_err());
    }
    assert_eq!(send(&app, "/").await.status(), StatusCode::OK);
    let metrics = to_bytes(send(&app, "/metrics").await.into_body(), 65536)
        .await
        .unwrap();
    let text = std::str::from_utf8(&metrics).unwrap();
    assert!(text.contains("hybrid_http_errors_total 2"));
    assert!(text.contains("hybrid_http_lifetime_seconds_count 5"));
}

#[tokio::test]
async fn stream_is_fallible_terminal_and_keeps_completion() {
    let mut stream = Model::from_provider(Local(Finish::Stop))
        .stream("q")
        .await
        .unwrap();
    let chunks: Vec<_> = (&mut stream).try_collect().await.unwrap();
    assert_eq!(chunks.len(), 12);
    assert_eq!(stream.finish().await.unwrap().text, chunks.concat());
    let mut stream = Model::from_provider(Local(Finish::Length))
        .stream("q")
        .await
        .unwrap();
    while let Ok(Some(_)) = stream.try_next().await {}
    assert!(stream.try_next().await.unwrap().is_none());
    assert!(matches!(stream.finish().await, Err(Error::InvalidOutput)));
}

#[cfg(feature = "chat")]
#[tokio::test]
async fn loopback_stream_and_forced_shutdown() {
    use std::time::Duration;
    use tokio::{net::TcpListener, sync::oneshot, time::timeout};
    timeout(Duration::from_secs(8), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let app = Router::new().route("/", get(scoped)).route(
            "/hold",
            get(|| async { Body::from_stream(stream::pending::<io::Result<String>>()) }),
        );
        let (stop, rx) = oneshot::channel();
        let server = tokio::spawn(
            Service::new(NonZeroUsize::MIN)
                .grace(Duration::from_millis(100))
                .serve(listener, app, async { rx.await.unwrap() }),
        );
        for _ in 0..3 {
            let response = client.get(&url).send().await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.text().await.unwrap(), "ok".repeat(12));
        }
        let held = client.get(format!("{url}/hold")).send().await.unwrap();
        assert_eq!(
            client.get(&url).send().await.unwrap().status(),
            StatusCode::TOO_MANY_REQUESTS
        );
        drop(held);
        loop {
            let next = client.get(format!("{url}/hold")).send().await.unwrap();
            if next.status() == StatusCode::OK {
                stop.send(()).unwrap();
                assert!(next.bytes().await.is_err());
                break;
            }
            tokio::task::yield_now().await;
        }
        server.await.unwrap().unwrap();
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn sse_never_confirms_truncated_output() {
    use axum::response::IntoResponse;
    for finish in [Finish::Stop, Finish::Length] {
        let response = Model::from_provider(Local(finish))
            .stream("q")
            .await
            .unwrap()
            .into_sse()
            .into_response();
        let data = to_bytes(response.into_body(), 4096).await.unwrap();
        let events = std::str::from_utf8(&data).unwrap();
        assert!(events.contains("event: delta"));
        assert_eq!(events.contains("event: done"), finish == Finish::Stop);
        assert_eq!(events.contains("event: failed"), finish == Finish::Length);
    }
}
