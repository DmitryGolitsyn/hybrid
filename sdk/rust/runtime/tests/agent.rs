#![cfg(all(feature = "agent", feature = "service"))]
use axum::{http::StatusCode, routing::post, Json, Router};
use hybrid_runtime::{prelude::*, DecisionSource, Limit, RuntimeError};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    convert::Infallible,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

struct Fixture {
    model: Model,
    log: Arc<Mutex<Vec<Value>>>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort()
    }
}
type Reply = (StatusCode, Json<Value>);
fn response(s: &str) -> Reply {
    (
        StatusCode::OK,
        Json(
            json!({"choices":[{"finish_reason":"stop","message":{"content":s}}],"usage":{"completion_tokens":12}}),
        ),
    )
}
fn decision(value: Value) -> Reply {
    response(&json!({"decision":value}).to_string())
}
async fn fixture(replies: Vec<Reply>) -> Fixture {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let replies = Arc::new(Mutex::new(VecDeque::from(replies)));
    let log = Arc::new(Mutex::new(Vec::new()));
    let requests = log.clone();
    let router = Router::new().route(
        "/",
        post(move |Json(request): Json<Value>| {
            requests.lock().unwrap().push(request);
            let reply = replies
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or((StatusCode::BAD_GATEWAY, Json(Value::Null)));
            async move { reply }
        }),
    );
    let task = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    Fixture {
        model: Model::new(&endpoint, "fixture").unwrap(),
        log,
        task,
    }
}

#[derive(Deserialize, JsonSchema, Debug, PartialEq)]
struct Invoice {
    amount: u32,
}
#[tokio::test]
async fn text_extraction_and_strict_boundary() {
    let f = fixture(vec![
        response("hello"),
        response(r#"{"answer":{"amount":10}}"#),
        response(r#"{"answer":{"amount":10,"unit":"wrong"}}"#),
        response(r#"{"answer":{"amount":10,"amount":20}}"#),
        response(r#"{"answer":{"amount":"ten"}}"#),
    ])
    .await;
    assert_eq!(f.model.ask("test").await.unwrap(), "hello");
    assert_eq!(
        f.model.extract::<Invoice>("receipt").await.unwrap(),
        Invoice { amount: 10 }
    );
    for _ in 0..3 {
        assert!(matches!(
            f.model.extract::<Invoice>("receipt").await,
            Err(Error::InvalidOutput)
        ))
    }
    let log = f.log.lock().unwrap();
    assert_eq!(log.len(), 5);
    assert!(log[0].get("response_format").is_none());
    assert_eq!(
        log[1]["response_format"]["json_schema"]["schema"]["properties"]["answer"]["properties"]
            ["amount"]["type"],
        "integer"
    );
}
#[derive(JsonSchema, Deserialize)]
struct Query {
    index: u8,
}
fn probe(count: Arc<AtomicUsize>) -> Tool {
    Tool::new("probe", move |q: Query| {
        count.fetch_add(1, Ordering::Relaxed);
        async move { Ok::<_, Infallible>(q.index == 1) }
    })
}
#[tokio::test]
async fn authorized_typed_read_then_result_no_shared_history() {
    let f = fixture(vec![
        decision(json!({"probe":{"index":1}})),
        decision(json!({"answer":true})),
        decision(json!({"answer":false})),
    ])
    .await;
    let count = Arc::new(AtomicUsize::new(0));
    let agent = Agent::new(f.model.clone()).tool(probe(count.clone()));
    assert!(agent.run::<bool>("one").await.unwrap());
    assert!(!agent.run::<bool>("two").await.unwrap());
    assert_eq!(count.load(Ordering::Relaxed), 1);
    let log = f.log.lock().unwrap();
    assert_eq!(
        log[1]["messages"][3]["content"],
        r#"{"data":true,"tool":"probe"}"#
    );
    assert_eq!(log[2]["messages"].as_array().unwrap().len(), 2);
}
#[tokio::test]
async fn no_io_on_unknown_ambiguous_malformed_or_exhausted_calls() {
    let call = || decision(json!({"probe":{"index":1}}));
    let f = fixture(vec![
        decision(json!({"write":{}})),
        decision(json!({"answer":true,"probe":{"index":1}})),
        decision(json!({"probe":{"index":1,"other":"x"}})),
        response(r#"{"decision":{"probe":{"index":0},"probe":{"index":1}}}"#),
        decision(json!({"probe":{"index":-1}})),
        call(),
        call(),
        call(),
        call(),
    ])
    .await;
    let count = Arc::new(AtomicUsize::new(0));
    let agent = Agent::new(f.model.clone()).tool(probe(count.clone()));
    assert!(matches!(
        agent
            .clone()
            .tool(probe(count.clone()))
            .run::<bool>("test")
            .await,
        Err(Error::InvalidTool)
    ));
    assert!(f.log.lock().unwrap().is_empty());
    assert!(matches!(
        agent.run::<bool>("test").await,
        Err(Error::UnknownTool)
    ));
    for _ in 0..4 {
        assert!(matches!(
            agent.run::<bool>("test").await,
            Err(Error::InvalidOutput)
        ))
    }
    for (policy, expected) in [
        (Policy::default().tool_calls(0), Limit::ToolCalls),
        (
            Policy::default().model_turns(1.try_into().unwrap()),
            Limit::ModelTurns,
        ),
    ] {
        assert!(
            matches!(agent.clone().policy(policy).run::<bool>("test").await,Err(Error::Limit(actual)) if actual==expected)
        )
    }
    assert_eq!(count.load(Ordering::Relaxed), 0);
    assert!(matches!(
        agent.run::<bool>("test").await,
        Err(Error::DuplicateCall)
    ));
    assert_eq!(count.load(Ordering::Relaxed), 1);
}
#[derive(Clone, Serialize)]
struct Incident {
    blocked: bool,
    private_ticket: String,
}
#[tokio::test]
async fn both_strategies_require_acceptance_and_refusal_cannot_fallback() {
    let f = fixture(vec![
        decision(json!({"answer":false})),
        response("bad"),
        (StatusCode::SERVICE_UNAVAILABLE, Json(Value::Null)),
        decision(json!({"answer":true})),
        (StatusCode::FORBIDDEN, Json(Value::Null)),
        decision(json!({"answer":false})),
    ])
    .await;
    let agent = Agent::new(f.model.clone());
    let run = Component::pure(|i: Incident| i.blocked)
        .with_agent(agent.clone())
        .project(|i| i.blocked)
        .reporting(|i, d| i.blocked == *d);
    let input = Incident {
        blocked: true,
        private_ticket: "not-for-provider".into(),
    };
    for source in [
        DecisionSource::Rejected,
        DecisionSource::Malformed,
        DecisionSource::Unavailable,
        DecisionSource::Model,
    ] {
        let report = run.run(input.clone()).await.unwrap();
        assert_eq!(report.source, source);
        assert!(report.value);
    }
    assert!(matches!(run.run(input.clone()).await, Err(Error::Refused)));
    assert!(!format!("{:?}", f.log.lock().unwrap()).contains("not-for-provider"));
    let invalid = Component::pure(|_: Incident| false)
        .with_agent(agent)
        .validate(|i, d| i.blocked == *d);
    assert!(matches!(invalid.run(input).await, Err(Error::Rejected)));
}
#[tokio::test]
async fn model_turn_budget_is_shared_across_the_whole_team() {
    let f = fixture(vec![
        decision(json!({"answer":true})),
        decision(json!({"answer":true})),
        decision(json!({"answer":true})),
    ])
    .await;
    let single = Policy::default().model_turns(1.try_into().unwrap());
    let worker = Component::pure(|v: bool| v)
        .with_agent(Agent::new(f.model.clone()).policy(single.clone()))
        .validate(|v, out| v == out);
    let panel = Team::new()
        .member(worker.clone())
        .member(worker)
        .judge(|_, votes| async move { Ok::<_, Infallible>(votes.into_iter().all(|v| v)) });
    assert!(panel.run(true).await.unwrap());
    assert!(matches!(
        panel.policy(single).run(true).await,
        Err(Error::Limit(Limit::ModelTurns))
    ));
    assert_eq!(f.log.lock().unwrap().len(), 3);
}
#[tokio::test]
async fn cancelled_or_oversized_input_never_reaches_transport() {
    let f = fixture(vec![]).await;
    let scope = Policy::new(1.try_into().unwrap(), Duration::from_secs(1)).scope();
    scope.cancel();
    assert!(matches!(
        f.model.ask_within(&scope, "question").await,
        Err(Error::Runtime(RuntimeError::Cancelled))
    ));
    assert!(matches!(
        f.model.ask("x".repeat(65536)).await,
        Err(Error::Limit(Limit::Payload))
    ));
    assert!(f.log.lock().unwrap().is_empty());
}

#[tokio::test]
async fn provider_sees_only_available_actions_and_cannot_bypass_a_required_read() {
    let f = fixture(vec![
        decision(json!({"answer":true})),
        decision(json!({"probe":{"index":1}})),
        decision(json!({"answer":true})),
    ])
    .await;
    let count = Arc::new(AtomicUsize::new(0));
    let agent = Agent::new(f.model.clone())
        .tool(probe(count.clone()))
        .require_tool()
        .policy(Policy::default().tool_calls(1));
    assert!(matches!(
        agent.run::<bool>("no read yet").await,
        Err(Error::Rejected)
    ));
    assert!(agent.run::<bool>("read, then finish").await.unwrap());
    assert_eq!(count.load(Ordering::Relaxed), 1);
    let log = f.log.lock().unwrap();
    let actions = |n: usize| {
        log[n]["response_format"]["json_schema"]["schema"]["properties"]["decision"]["required"]
            .clone()
    };
    assert_eq!(actions(1), json!(["probe"]));
    assert_eq!(actions(2), json!(["answer"]));
}
