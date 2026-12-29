#![cfg(all(feature = "agent", feature = "service"))]
use axum::{routing::post, Json, Router};
use hybrid_runtime::{prelude::*, provider::*, Limit, Runtime, RuntimeError};
use serde_json::{json, Value};
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering::SeqCst},
        Arc,
    },
    time::Duration,
};

struct Fake(&'static str, Finish);
impl Provider for Fake {
    async fn generate(&self, req: Request, out: &mut Output) -> Result<Metadata, Error> {
        assert!(!req.messages.is_empty());
        assert!(req.remaining > Duration::ZERO);
        out.push(self.0).await?;
        Ok(Metadata {
            finish: self.1,
            usage: Some(Usage {
                prompt_tokens: Some(1),
                completion_tokens: 2,
            }),
        })
    }
}
#[tokio::test]
async fn custom_provider_obeys_validation_policy_and_authorization() {
    let model = Model::from_provider(Fake("hello", Finish::Stop));
    assert_eq!(model.ask("q").await.unwrap(), "hello");
    let short = model
        .clone()
        .policy(Policy::default().output_tokens(1.try_into().unwrap()));
    assert!(matches!(short.ask("q").await, Err(Error::InvalidOutput)));
    let model = Model::from_provider(Fake("unfinished", Finish::Length));
    assert_eq!(
        model.inspect("q").await.unwrap().metadata.finish,
        Finish::Length
    );
    assert!(matches!(model.ask("q").await, Err(Error::InvalidOutput)));
    assert!(matches!(
        model.stream("q").await.unwrap().finish().await,
        Err(Error::InvalidOutput)
    ));
    let model = Model::from_provider(Fake(r#"{"answer":42}"#, Finish::Stop));
    assert_eq!(model.extract::<u32>("q").await.unwrap(), 42);
    let agent = Agent::new(Model::from_provider(Fake(
        r#"{"decision":{"unregistered":1}}"#,
        Finish::Stop,
    )));
    assert!(matches!(
        agent.run::<u32>("q").await,
        Err(Error::UnknownTool)
    ));
}

struct Slow;
impl Provider for Slow {
    async fn generate(&self, _: Request, out: &mut Output) -> Result<Metadata, Error> {
        out.push("first").await?;
        std::future::pending().await
    }
}
#[tokio::test]
async fn first_delta_is_live_and_cancellation_releases_admission() {
    let scope = Runtime::serial().scope(Duration::from_secs(3));
    let model = Model::from_provider(Slow);
    let mut stream = model.stream_within(&scope, "q").await.unwrap();
    assert_eq!(stream.next().await.unwrap().as_deref(), Some("first"));
    scope.cancel();
    assert!(matches!(
        stream.next().await,
        Err(Error::Runtime(RuntimeError::Cancelled))
    ));
    let policy = Policy::new(1.try_into().unwrap(), Duration::from_secs(2));
    let model = model.policy(policy);
    for _ in 0..2 {
        let mut stream = model.stream("q").await.unwrap();
        assert!(stream.next().await.unwrap().is_some());
    }
}

#[tokio::test]
async fn http_stream_requires_stop_and_done() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let model = Model::new(
        &format!("http://{}", listener.local_addr().unwrap()),
        "fixture",
    )
    .unwrap();
    let router = Router::new().route(
        "/",
        post(|Json(req): Json<Value>| async move {
            assert_eq!(req["stream"], true);
            let first = json!({"choices":[{"index":0,"delta":{"content":"Привет"}}]});
            let last = json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]});
            let usage = json!({"choices":[],"usage":{"completion_tokens":2}});
            let end = if req["messages"][0]["content"] == "ok" {
                "data: [DONE]\n\n"
            } else {
                ""
            };
            (
                [("content-type", "text/event-stream")],
                format!("data: {first}\r\n\r\ndata: {last}\n\ndata: {usage}\n\n{end}"),
            )
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let answer = model.stream("ok").await.unwrap().finish().await.unwrap();
    assert_eq!(answer.text, "Привет");
    assert_eq!(answer.metadata.usage.unwrap().completion_tokens, 2);
    assert!(matches!(
        model.stream("broken").await.unwrap().finish().await,
        Err(Error::InvalidOutput)
    ));
    server.abort();
}

struct Voter(Arc<AtomicUsize>);
impl Provider for Voter {
    async fn generate(&self, _: Request, out: &mut Output) -> Result<Metadata, Error> {
        self.0.fetch_add(1, SeqCst);
        out.push(r#"{"decision":{"answer":1}}"#).await?;
        Ok(Metadata::default())
    }
}
#[tokio::test]
async fn parallel_agents_have_one_turn_budget() {
    let calls = Arc::new(AtomicUsize::new(0));
    let voter = Component::pure(|n: u32| n)
        .with_agent(Agent::new(Model::from_provider(Voter(calls.clone()))))
        .validate(|_, _| true);
    let panel = Team::new()
        .parallel(2.try_into().unwrap())
        .policy(Policy::default().model_turns(1.try_into().unwrap()))
        .member(voter.clone())
        .member(voter)
        .judge(async |_, votes| Ok::<_, std::convert::Infallible>(votes[0]));
    assert!(matches!(
        panel.run(1).await,
        Err(Error::Limit(Limit::ModelTurns))
    ));
    assert_eq!(calls.load(SeqCst), 1);
}

#[tokio::test]
async fn sse_framing_keeps_wire_budget_and_strict_completion() {
    use axum::body::Body;
    use futures_util::stream;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let model = Model::new(
        &format!("http://{}", listener.local_addr().unwrap()),
        "test",
    )
    .unwrap();
    async fn fixture(Json(req): Json<Value>) -> Body {
        let text=": heartbeat\r\n\r\ndata: {\"choices\":\r\ndata: [{\"index\":0,\"delta\":{\"content\":\"Я\"},\"finish_reason\":\"stop\"}]}\r\n\r\ndata: [DONE]\r\n\r\n";
        let chunks = match req["messages"][0]["content"].as_str().unwrap() {
            "utf8" => text.bytes().map(|b| vec![b]).collect(),
            "limit" => vec![vec![b':'; 1024 * 1024 + 1], text.as_bytes().to_vec()],
            "bom" => vec![vec![0xef], vec![0xbb, 0xbf], text.as_bytes().to_vec()],
            "early" => vec![b"data: [DONE]\n\n".to_vec()],
            _ => vec![b"data: not-json\n\n".to_vec()],
        };
        Body::from_stream(stream::iter(
            chunks.into_iter().map(Ok::<_, std::io::Error>),
        ))
    }
    let app = Router::new().route("/", post(fixture));
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    assert_eq!(
        model
            .stream("utf8")
            .await
            .unwrap()
            .finish()
            .await
            .unwrap()
            .text,
        "Я"
    );
    for q in ["early", "invalid", "bom"] {
        assert!(matches!(
            model.stream(q).await.unwrap().finish().await,
            Err(Error::InvalidOutput)
        ));
    }
    assert!(matches!(
        model.stream("limit").await.unwrap().finish().await,
        Err(Error::Limit(Limit::Payload))
    ));
    server.abort();
}
