//! Each investigation owns a single financial ceiling, even after losing its session.
use hybrid::model::{Budget, MicroUsd, Model, Response, Session, Tariff, Tokens};
use hybrid::{Limits, Outcome, Proposal, Run, RunError};
use std::time::Duration;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Section {
    Waits,
}

struct Metered {
    calls: usize,
    response: Response<Section, Section>,
}

impl Model<Section, bool, Section> for Metered {
    fn propose(
        &mut self,
        _: &[(Section, bool)],
        _: Tokens,
        _: Duration,
    ) -> Response<Section, Section> {
        self.calls += 1;
        self.response.clone()
    }
}

fn verify(usage: Option<Tokens>) {
    let limits = Limits {
        decisions: 5,
        reads: 3,
        models: 2,
    };
    let budget = Budget {
        ceiling: MicroUsd(1100),
        limit: Tokens {
            input: 1000,
            output: 50,
        },
        tariff: Tariff {
            input: MicroUsd(1000),
            output: MicroUsd(2000),
        },
        timeout: Duration::from_secs(5),
    };
    let mut run = Run::new(limits, [Section::Waits], |seen, result| {
        seen.contains(&(*result, true))
    });
    let mut provider = Metered {
        calls: 0,
        response: Response::Answer {
            proposal: Proposal::Read(Section::Waits),
            usage,
        },
    };
    let turns = Session::new(&mut run, budget)
        .consult(&mut provider, |_| true)
        .unwrap();
    assert_eq!(turns.len(), 1);
    let bill = turns[0].settlement;
    assert_eq!(
        bill.remaining.0 + bill.charge.unwrap_or(bill.reserved).0,
        budget.ceiling.0
    );
    assert_eq!(
        bill.charge,
        usage.filter(|t| t.input <= 1000).map(|_| MicroUsd(20))
    );
    let before = run.remaining();
    let rebound = Session::new(&mut run, budget).consult(&mut provider, |_| true);
    assert_eq!(provider.calls, 1, "a new session reset the budget");
    assert_eq!(rebound, Err(RunError::UnexpectedEvent));
    assert_eq!(run.remaining(), before);
    assert_eq!(
        Session::new(&mut run, budget).replay(&turns),
        Err(RunError::UnexpectedEvent)
    );
    let outcome = run
        .execute(
            |seen| {
                if seen.is_empty() {
                    Proposal::Read(Section::Waits)
                } else {
                    Proposal::Finish(Section::Waits)
                }
            },
            |_| true,
        )
        .unwrap();
    assert_eq!(outcome, Outcome::Finished(Section::Waits));
}

#[test]
fn isolated_budgets_under_contention() {
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                for _ in 0..256 {
                    verify(Some(Tokens {
                        input: 10,
                        output: 5,
                    }));
                    verify(None);
                    verify(Some(Tokens {
                        input: 1001,
                        output: 5,
                    }));
                }
            });
        }
    });
}
