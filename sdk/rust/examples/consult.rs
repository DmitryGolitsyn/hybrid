//! Replay the model phase of a bounded investigation with native value types.
use hybrid::model::{Budget, MicroUsd, Model, Response, Session, Tariff, Tokens};
use hybrid::{Limits, Outcome, Proposal, Rejection, Run};
use std::time::Duration;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Section {
    Waits,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Signal {
    Present,
}

struct RepeatingModel;
impl Model<Section, Signal, Section> for RepeatingModel {
    fn propose(
        &mut self,
        _: &[(Section, Signal)],
        _: Tokens,
        _: Duration,
    ) -> Response<Section, Section> {
        Response::Answer {
            proposal: Proposal::Read(Section::Waits),
            usage: Some(Tokens {
                input: 90,
                output: 13,
            }),
        }
    }
}

fn investigation() -> Run<Section, Signal, Section> {
    Run::new(
        Limits {
            decisions: 5,
            reads: 3,
            models: 2,
        },
        [Section::Waits],
        |seen, result| seen.contains(&(*result, Signal::Present)),
    )
}

fn budget() -> Budget {
    Budget {
        ceiling: MicroUsd(3000),
        tariff: Tariff {
            input: MicroUsd(1000),
            output: MicroUsd(2000),
        },
        limit: Tokens {
            input: 1024,
            output: 64,
        },
        timeout: Duration::from_secs(10),
    }
}

fn main() -> Result<(), hybrid::RunError> {
    let mut run = investigation();
    let turns =
        Session::new(&mut run, budget()).consult(&mut RepeatingModel, |_| Signal::Present)?;
    assert_eq!(turns.len(), 2);
    assert_eq!(turns[1].outcome, Outcome::Rejected(Rejection::Repeat));
    let mut history = investigation();
    Session::new(&mut history, budget()).replay(&turns)?;
    assert_eq!(history.observations(), run.observations());
    assert_eq!(history.remaining(), run.remaining());
    let result = run.execute(|seen| Proposal::Finish(seen[0].0), |_| unreachable!())?;
    assert_eq!(result, Outcome::Finished(Section::Waits));
    println!("LOCK_WAITS, two calls, one read");
    Ok(())
}

#[test]
fn rejects_repeat_and_replays() {
    main().unwrap();
}

#[test]
fn reserve_before_request() {
    let mut run = investigation();
    let original = run.remaining();
    let tight = Budget {
        ceiling: MicroUsd(1151),
        ..budget()
    };
    let turns = Session::new(&mut run, tight)
        .consult(&mut RepeatingModel, |_| unreachable!())
        .unwrap();
    assert!(turns.is_empty());
    assert_eq!(run.remaining(), original);
}

#[test]
fn replay_rejects_missing_evidence() {
    let mut run = investigation();
    let mut turns = Session::new(&mut run, budget())
        .consult(&mut RepeatingModel, |_| Signal::Present)
        .unwrap();
    turns[0].observed = None;
    assert!(Session::new(&mut investigation(), budget())
        .replay(&turns)
        .is_err());
}
