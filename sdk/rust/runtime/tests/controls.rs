#![cfg(feature = "tokio")]
use hybrid_runtime::protocol::{
    model::{Budget, MicroUsd, Response, Session, Tariff, Tokens},
    Limits, Outcome, Proposal, Run, RunError,
};
use hybrid_runtime::{Runtime, RuntimeError};
use std::{future::pending, time::Duration};
use tokio::time::{advance, sleep};

#[tokio::test(start_paused = true)]
async fn absolute_deadline_covers_later_calls_and_clones() {
    let scope = Runtime::serial().scope(Duration::from_secs(5));
    scope.run(sleep(Duration::from_secs(3))).await.unwrap();
    let later = scope.clone();
    assert_eq!(later.remaining(), Ok(Duration::from_secs(2)));
    assert_eq!(
        later.run(sleep(Duration::from_secs(3))).await,
        Err(RuntimeError::Deadline)
    );
    assert_eq!(
        scope.run(async { panic!("expired future polled") }).await,
        Err::<(), _>(RuntimeError::Deadline)
    );
}
#[tokio::test(start_paused = true)]
async fn saturation_and_cancellation_release_a_single_slot() {
    let host = Runtime::serial();
    let first = host.scope(Duration::from_secs(30));
    let cancel = first.clone();
    let handle = tokio::spawn(async move { first.run(pending::<()>()).await });
    tokio::task::yield_now().await;
    let second = host.scope(Duration::from_secs(5));
    assert_eq!(
        second.run(async { panic!("busy task polled") }).await,
        Err::<(), _>(RuntimeError::Busy)
    );
    cancel.cancel();
    assert_eq!(handle.await.unwrap(), Err(RuntimeError::Cancelled));
    assert_eq!(second.run(async { 42 }).await, Ok(42));
    advance(Duration::from_secs(6)).await;
    assert_eq!(second.remaining(), Err(RuntimeError::Deadline));
}
fn budget() -> Budget {
    Budget {
        ceiling: MicroUsd(200),
        tariff: Tariff {
            input: MicroUsd(1000),
            output: MicroUsd(1000),
        },
        limit: Tokens {
            input: 80,
            output: 20,
        },
        timeout: Duration::from_secs(3),
    }
}
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Fact {
    Waits,
}
fn diagnosis() -> Run<Fact, bool, Fact> {
    Run::new(
        Limits {
            decisions: 3,
            reads: 1,
            models: 2,
        },
        [Fact::Waits],
        |facts, answer| facts.contains(&(*answer, true)),
    )
}
#[tokio::test(start_paused = true)]
async fn unknown_usage_stays_reserved_and_delegation_cannot_restart() {
    let mut run = diagnosis();
    let scope = Runtime::serial().scope(Duration::from_secs(1));
    let turns = scope
        .consult(
            &mut run,
            budget(),
            async |_, _, bound| {
                assert_eq!(bound, Duration::from_secs(1));
                pending().await
            },
            |_| unreachable!(),
        )
        .await
        .unwrap();
    assert_eq!(turns.len(), 1);
    assert_eq!(turns[0].response, Response::Deadline);
    assert_eq!(turns[0].settlement.charge, None);
    assert_eq!(turns[0].settlement.remaining, MicroUsd(100));
    let fresh = Runtime::serial().scope(Duration::from_secs(1));
    let result = fresh
        .consult(
            &mut run,
            budget(),
            async |_, _, _| unreachable!(),
            |_| unreachable!(),
        )
        .await;
    assert_eq!(
        result,
        Err(RuntimeError::Protocol(RunError::UnexpectedEvent))
    );
}
#[tokio::test(start_paused = true)]
async fn async_model_to_sync_replay() {
    let mut run = diagnosis();
    let scope = Runtime::serial().scope(Duration::from_secs(10));
    let turns = scope
        .consult(
            &mut run,
            budget(),
            async |facts, _, _| {
                sleep(Duration::from_millis(5)).await;
                let proposal = if facts.is_empty() {
                    Proposal::Read(Fact::Waits)
                } else {
                    Proposal::Finish(Fact::Waits)
                };
                Response::Answer {
                    proposal,
                    usage: Some(Tokens {
                        input: 3,
                        output: 1,
                    }),
                }
            },
            |_| true,
        )
        .await
        .unwrap();
    assert_eq!(run.outcome(), &Outcome::Finished(Fact::Waits));
    let mut replay = diagnosis();
    Session::new(&mut replay, budget()).replay(&turns).unwrap();
    assert_eq!(replay.remaining(), run.remaining());
    assert_eq!(replay.outcome(), run.outcome());
}

#[tokio::test(start_paused = true)]
async fn cancellation_before_and_during_provider_have_distinct_accounting() {
    let runtime = Runtime::serial();
    let first = runtime.scope(Duration::from_secs(5));
    let mut run = diagnosis();
    let before = run.remaining();
    first.cancel();
    let outcome = first
        .consult(
            &mut run,
            budget(),
            async |_, _, _| unreachable!(),
            |_| unreachable!(),
        )
        .await;
    assert_eq!(outcome, Err(RuntimeError::Cancelled));
    assert_eq!(before, run.remaining());

    let second = runtime.scope(Duration::from_secs(5));
    let control = second.clone();
    let turns = second
        .consult(
            &mut run,
            budget(),
            async |_, _, _| {
                control.cancel();
                Response::Answer {
                    proposal: Proposal::Read(Fact::Waits),
                    usage: None,
                }
            },
            |_| unreachable!(),
        )
        .await
        .unwrap();
    assert_eq!(turns.len(), 1);
    assert_eq!(turns[0].response, Response::Deadline);
    assert_eq!(turns[0].settlement.remaining, MicroUsd(100));
    assert_eq!(second.remaining(), Err(RuntimeError::Cancelled));
    let mut replay = diagnosis();
    Session::new(&mut replay, budget()).replay(&turns).unwrap();
    assert_eq!(run.outcome(), replay.outcome());
}

#[tokio::test]
async fn lookup_preserves_roles_limits_and_validation() {
    use hybrid_runtime::coordination::{Fact as Event, Plan, Role, Stage};
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
    enum Team {
        Warehouse,
        Catalog,
    }
    use Team::*;
    let scope = Runtime::serial().scope(Duration::from_secs(2));
    for allowed in [true, false] {
        let run = || {
            Run::new(
                Limits {
                    decisions: 2,
                    reads: 1,
                    models: 0,
                },
                [Fact::Waits],
                move |seen, answer| allowed && seen.contains(&(Fact::Waits, *answer)),
            )
        };
        let explicit = Plan::new(Stage::reactions(
            [
                Role::new(Warehouse, |_| async { Some(Proposal::Read(Fact::Waits)) })
                    .reads([Fact::Waits]),
            ],
            [Role::new(Catalog, |view| async move {
                match view.event {
                    Some(Event::Checked(_, value)) => Some(Proposal::Finish(value)),
                    _ => None,
                }
            })
            .can_finish()],
        ));
        let expected = scope.coordinate(run(), explicit, |_| async { true }).await;
        let actual = scope
            .coordinate(
                run(),
                Stage::lookup(Warehouse, Catalog, Fact::Waits),
                |_| async { true },
            )
            .await;
        match (expected, actual) {
            (Ok(a), Ok(b)) => {
                assert_eq!(a.outcome, b.outcome);
                assert_eq!(a.remaining, b.remaining);
                assert_eq!(a.turns, b.turns);
                assert_eq!(a.seen, b.seen);
                assert_eq!(a.halt, b.halt);
                assert_eq!(a.deliveries, b.deliveries);
                assert_eq!(matches!(b.outcome, Outcome::Finished(true)), allowed);
            }
            (Err(a), Err(b)) if !allowed => assert_eq!(a, b),
            _ => panic!("lookup changed the contract"),
        }
    }
}
