#![cfg(feature = "tokio")]
use hybrid_runtime::protocol::{
    model::{Budget, ReadStop, Response, Session, Tokens},
    Limits, Outcome,
    Proposal::{self, Finish, Read},
    Run, Stop,
};
use hybrid_runtime::{
    coordination::{Bounds, Control, Halt, Plan, Role, Stage, Verdict, View},
    Runtime, RuntimeError,
};
use std::{
    future::{pending, ready},
    time::Duration,
};

#[derive(Clone, Copy, Eq, PartialEq, Hash, Debug)]
enum Actor {
    Probe,
    Verdict,
    Controller,
}
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
enum Item {
    Queue,
}
#[derive(Clone, Copy, Eq, PartialEq, Debug)]
enum Load {
    High,
}

fn task() -> Run<Item, Load, Load> {
    Run::new(
        Limits {
            decisions: 4,
            reads: 1,
            models: 2,
        },
        [Item::Queue],
        |facts, answer| facts.contains(&(Item::Queue, *answer)),
    )
}
fn probe() -> Role<Actor, Item, Load, Load> {
    Role::new(Actor::Probe, |view: View<Item, Load>| async move {
        view.seen.is_empty().then_some(Read(Item::Queue))
    })
    .reads([Item::Queue])
}
fn verdict() -> Role<Actor, Item, Load, Load> {
    Role::new(Actor::Verdict, |view: View<Item, Load>| async move {
        view.seen.first().map(|(_, value)| Finish(*value))
    })
    .can_finish()
}
fn controller() -> Role<Actor, Item, Load, Load> {
    Role::new(Actor::Controller, |view: View<Item, Load>| async move {
        Some(
            view.seen
                .first()
                .map_or(Read(Item::Queue), |(_, value)| Finish(*value)),
        )
    })
    .reads([Item::Queue])
    .can_finish()
}
#[tokio::test]
async fn six_async_compositions_share_the_same_contract() {
    let plans = [
        Plan::new(Stage::pipeline([probe(), verdict()])),
        Plan::new(Stage::orchestrate(controller())),
        Plan::new(Stage::reactions([probe()], [verdict()])),
        Plan::new(Stage::agent(controller())),
        Plan::new(Stage::team([probe(), verdict()])),
        Plan::new(Stage::pipeline([probe()])).then(Stage::reactions([], [verdict()])),
    ];
    for (index, plan) in plans.into_iter().enumerate() {
        let scope = Runtime::serial().scope(Duration::from_secs(2));
        let report = scope
            .coordinate(
                task(),
                plan.judge(|_, _| async {
                    tokio::task::yield_now().await;
                    Verdict::Relevant
                }),
                |_| async {
                    tokio::task::yield_now().await;
                    Load::High
                },
            )
            .await
            .unwrap();
        assert_eq!(report.outcome, Outcome::Finished(Load::High));
        assert_eq!(report.seen, [(Item::Queue, Load::High)]);
        assert_eq!(report.reviews, 1);
        assert_eq!(report.remaining.models, if index == 3 { 0 } else { 2 });
    }
}
#[tokio::test(start_paused = true)]
async fn judge_and_role_are_bounded_and_revocation_prevents_io() {
    let runtime = Runtime::serial();
    let scope = || runtime.scope(Duration::from_secs(1));
    let plan = || Plan::new(Stage::orchestrate(controller()));
    let forbidden = |_| ready(should_not_read());
    fn should_not_read() -> Load {
        panic!("unauthorized reader")
    }
    let stopped = scope()
        .coordinate(
            task(),
            plan().judge(|_, _| async { Verdict::OffTopic }),
            forbidden,
        )
        .await
        .unwrap();
    assert_eq!(stopped.halt, Some(Halt::OffTopic));
    let denied = scope()
        .coordinate(
            task(),
            plan().control(|| ready(Some(Control::Deny))),
            forbidden,
        )
        .await
        .unwrap();
    assert_eq!(denied.outcome, Outcome::Stopped(Stop::Denied));
    let exhausted = scope()
        .coordinate(
            task(),
            plan().bounds(Bounds {
                turns: 0,
                ..Bounds::default()
            }),
            forbidden,
        )
        .await
        .unwrap();
    assert!(matches!(exhausted.halt, Some(Halt::Limit(_))));
    assert!(matches!(
        scope()
            .coordinate(task(), plan().judge(|_, _| pending()), forbidden)
            .await,
        Err(RuntimeError::Deadline)
    ));
    let slow = Role::new(Actor::Probe, |_| pending::<Option<Proposal<Item, Load>>>());
    assert!(matches!(
        scope()
            .coordinate(task(), Plan::new(Stage::team([slow])), forbidden)
            .await,
        Err(RuntimeError::Deadline)
    ));
}
#[tokio::test(start_paused = true)]
async fn timeout_after_the_model_is_replayable_without_fabricated_evidence() {
    let scope = Runtime::serial().scope(Duration::from_secs(1));
    let budget = Budget::local(
        Tokens {
            input: 64,
            output: 4,
        },
        Duration::from_secs(3),
    );
    let mut run = task();
    let turns = scope
        .consult_io(
            &mut run,
            budget,
            |_, _, _| {
                ready(Response::Answer {
                    proposal: Read(Item::Queue),
                    usage: Some(Tokens {
                        input: 30,
                        output: 1,
                    }),
                })
            },
            |_| pending(),
        )
        .await
        .unwrap();
    assert_eq!(turns.len(), 1);
    assert_eq!(turns[0].observed, None);
    assert_eq!(turns[0].interrupted, Some(ReadStop::Deadline));
    assert!(turns[0].settlement.charge.is_some());
    let mut replay = task();
    Session::new(&mut replay, budget).replay(&turns).unwrap();
    assert_eq!(replay.outcome(), &Outcome::Stopped(Stop::Deadline));
    assert_eq!(replay.remaining(), run.remaining());
    let mut tampered = turns;
    tampered[0].observed = Some((Item::Queue, Load::High));
    assert!(Session::new(&mut task(), budget).replay(&tampered).is_err());
}
#[tokio::test(start_paused = true)]
async fn cancelled_reader_cannot_leave_a_pending_intent() {
    let scope = Runtime::serial().scope(Duration::from_secs(1));
    let mut run = task();
    let result = scope
        .execute(&mut run, |_| Read(Item::Queue), |_| pending())
        .await;
    assert_eq!(result, Err(RuntimeError::Deadline));
    assert_eq!(run.outcome(), &Outcome::Stopped(Stop::Deadline));
}

#[tokio::test]
async fn unsupported_diagnosis_is_not_evidence_for_fallback() {
    let scope = Runtime::serial().scope(Duration::from_secs(2));
    let mut run = task();
    let budget = Budget::local(
        Tokens {
            input: 64,
            output: 4,
        },
        Duration::from_secs(1),
    );
    let turns = scope
        .consult_io(
            &mut run,
            budget,
            |_, _, _| {
                ready(Response::Answer {
                    proposal: Finish(Load::High),
                    usage: Some(Tokens {
                        input: 30,
                        output: 1,
                    }),
                })
            },
            |_| async { panic!("finish cannot read") },
        )
        .await
        .unwrap();
    assert_eq!(
        turns[0].outcome,
        Outcome::Rejected(hybrid_runtime::protocol::Rejection::Unsupported)
    );
    assert!(run.observations().is_empty());
    let outcome = scope
        .execute(
            &mut run,
            |facts| {
                if facts.is_empty() {
                    Read(Item::Queue)
                } else {
                    Finish(Load::High)
                }
            },
            |_| ready(Load::High),
        )
        .await
        .unwrap();
    assert_eq!(outcome, Outcome::Finished(Load::High));
}

#[tokio::test]
async fn immediate_reads_leave_room_for_cooperative_cancellation() {
    let scope = Runtime::serial().scope(Duration::from_secs(2));
    let mut run = task();
    let (result, ()) = tokio::join!(biased;
        scope.execute(&mut run, |facts| if facts.is_empty(){Read(Item::Queue)}else{Finish(Load::High)}, |_|ready(Load::High)),
        async {scope.cancel()}
    );
    assert_eq!(result, Err(RuntimeError::Cancelled));
    assert_eq!(run.observations(), [(Item::Queue, Load::High)]);
    assert_eq!(run.outcome(), &Outcome::Stopped(Stop::Cancelled));
}

#[tokio::test]
async fn one_shot_rules_make_a_single_trusted_read() {
    let scope = Runtime::serial().scope(Duration::from_secs(2));
    let mut reads = 0;
    let report = scope
        .task(task(), |facts| {
            if facts.is_empty() {
                Read(Item::Queue)
            } else {
                Finish(Load::High)
            }
        })
        .run(|_| {
            reads += 1;
            ready(Load::High)
        })
        .await
        .unwrap();
    assert_eq!(report.outcome, Outcome::Finished(Load::High));
    assert!(!report.model_read());
    assert_eq!(reads, 1);
}

#[cfg(all(feature = "chat", feature = "service"))]
#[tokio::test]
async fn one_shot_advice_shares_a_reader_and_keeps_replay_evidence() {
    use axum::{routing::post, Router};
    use hybrid_runtime::chat::{Chat, Choice};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().route(
        "/",
        post(async || {
            axum::Json(serde_json::json!({
                "choices":[{"finish_reason":"stop","message":{"content":"{\"choice\":\"queue\"}"}}],
                "usage":{"prompt_tokens":10,"completion_tokens":2}
            }))
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let advisor = Chat::new(endpoint.parse().unwrap(), "fixture")
        .unwrap()
        .choices([Choice::read("queue", Item::Queue)])
        .unwrap();
    let scope = Runtime::serial().scope(Duration::from_secs(3));
    let budget = Budget::local(
        Tokens {
            input: 64,
            output: 4,
        },
        Duration::from_secs(1),
    );
    let mut reads = 0;
    let report = scope
        .task(task(), |facts| Finish(facts[0].1))
        .with_model(&advisor, budget, |_| "query".into())
        .run(|_| {
            reads += 1;
            ready(Load::High)
        })
        .await
        .unwrap();
    assert!(report.model_read());
    assert_eq!(reads, 1);
    assert_eq!(report.outcome, Outcome::Finished(Load::High));
    let mut replay = task();
    Session::new(&mut replay, budget)
        .replay(&report.turns)
        .unwrap();
    assert_eq!(replay.observations(), [(Item::Queue, Load::High)]);
    server.abort();
}
