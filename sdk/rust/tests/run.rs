use hybrid::{Event::*, Intent, Limits, Outcome::*, Proposal::*, Rejection, Run, RunError, Stop};
use hybrid::{MessageId, Revision};

type Search = Run<u8, bool, u8>;

fn search(decisions: u32, reads: u32, models: u32) -> Search {
    Run::new(
        Limits {
            decisions,
            reads,
            models,
        },
        [1, 2],
        |seen, result| seen.contains(&(*result, true)),
    )
}

#[test]
fn duplicates_never_reissue_even_after_cancellation() {
    let mut run = search(3, 2, 1);
    let read = Propose(Read(1));
    let original = run
        .deliver(MessageId(18), Revision(0), read.clone())
        .unwrap();
    assert_eq!(original.intent, Some(Intent::Read(1)));
    assert!(run.is_pending(original.revision));
    let remaining = run.remaining();
    for revision in [1, 2] {
        let replay = run
            .deliver(MessageId(18), Revision(0), read.clone())
            .unwrap();
        assert!(replay.duplicate);
        assert_eq!(replay.revision, original.revision);
        assert_eq!(replay.outcome, Waiting);
        assert_eq!(replay.intent, None);
        assert_eq!(run.remaining(), remaining);
        assert_eq!(run.revision(), revision);
        assert_eq!(
            run.deliver(MessageId(18), Revision(0), Cancel),
            Err(RunError::Conflict)
        );
        if revision == 1 {
            assert_eq!(
                run.deliver(MessageId(19), Revision(1), Cancel)
                    .unwrap()
                    .outcome,
                Stopped(Stop::Cancelled)
            );
        }
    }
    assert!(!run.is_pending(original.revision));
    assert_eq!(run.outcome(), &Stopped(Stop::Cancelled));
    assert_eq!(
        run.step(Observed {
            request: 1,
            value: true
        }),
        Err(RunError::Closed)
    );
    assert!(run.observations().is_empty());
}

#[test]
fn stale_and_mismatched_messages_do_not_mutate_or_consume_ids() {
    let mut run = search(3, 2, 1);
    let ask = run
        .deliver(MessageId(7), Revision(0), RequestModel)
        .unwrap();
    assert_eq!(ask.intent, Some(Intent::AskModel));
    assert_eq!(
        run.deliver(MessageId(8), Revision(0), Cancel),
        Err(RunError::StaleRevision)
    );
    for event in [
        Propose(Read(1)),
        RequestModel,
        Observed {
            request: 1,
            value: true,
        },
        ModelReply {
            request: 2,
            proposal: Some(Read(2)),
        },
    ] {
        assert_eq!(
            run.deliver(MessageId(8), Revision(1), event),
            Err(RunError::UnexpectedEvent)
        );
    }
    assert_eq!(
        run.execute(|_| panic!(), |_| panic!()),
        Err(RunError::UnexpectedEvent)
    );
    assert_eq!(
        run.remaining(),
        Limits {
            decisions: 2,
            reads: 2,
            models: 0
        }
    );
    let reply = ModelReply {
        request: 1,
        proposal: Some(Read(1)),
    };
    let read = run
        .deliver(MessageId(8), Revision(1), reply.clone())
        .unwrap();
    assert_eq!(read.intent, Some(Intent::Read(1)));
    assert_eq!(
        run.deliver(MessageId(8), Revision(1), reply)
            .unwrap()
            .intent,
        None
    );
    assert_eq!(
        run.step(Observed {
            request: 1,
            value: true
        }),
        Err(RunError::UnexpectedEvent)
    );
    assert_eq!(
        run.step(Observed {
            request: 2,
            value: true
        })
        .unwrap()
        .outcome,
        Ready
    );
    assert_eq!(run.observations(), &[(1, true)]);
    assert_eq!(
        run.remaining(),
        Limits {
            decisions: 2,
            reads: 1,
            models: 0
        }
    );
}

#[test]
fn no_refunds_on_strategy_switch_and_last_choice_can_finish() {
    let mut run = search(3, 1, 1);
    let request = run.step(RequestModel).unwrap().revision;
    assert_eq!(
        run.step(ModelReply {
            request,
            proposal: None
        })
        .unwrap()
        .outcome,
        Rejected(Rejection::MissingReply)
    );
    assert_eq!(run.step(RequestModel), Err(RunError::ModelLimit));
    let output = run
        .execute(
            |seen| if seen.is_empty() { Read(1) } else { Finish(1) },
            |_| true,
        )
        .unwrap();
    assert_eq!(output, Finished(1));
    assert_eq!(
        run.remaining(),
        Limits {
            decisions: 0,
            reads: 0,
            models: 0
        }
    );
    assert_eq!(run.step(Cancel), Err(RunError::Closed));
    assert_eq!(
        run.execute(|_| panic!(), |_| panic!()).unwrap(),
        Finished(1)
    );
}

#[test]
fn waiting_for_another_model_is_not_progress() {
    let mut run = search(4, 3, 3);
    for expected in [Rejected(Rejection::Unsupported), Stopped(Stop::NoProgress)] {
        let request = run.step(RequestModel).unwrap().revision;
        let receipt = run
            .step(ModelReply {
                request,
                proposal: Some(Finish(1)),
            })
            .unwrap();
        assert_eq!(receipt.outcome, expected);
        assert!(receipt.intent.is_none());
    }
    assert_eq!(
        run.remaining(),
        Limits {
            decisions: 2,
            reads: 3,
            models: 1
        }
    );
}

#[test]
fn a_new_observation_resets_the_rejection_streak() {
    let mut run = search(4, 2, 0);
    assert_eq!(
        run.step(Propose(Invalid)).unwrap().outcome,
        Rejected(Rejection::Invalid)
    );
    let request = run.step(Propose(Read(1))).unwrap().revision;
    assert_eq!(
        run.step(Observed {
            request,
            value: false
        })
        .unwrap()
        .outcome,
        Ready
    );
    assert_eq!(
        run.step(Propose(Read(1))).unwrap().outcome,
        Rejected(Rejection::Repeat)
    );
    assert_eq!(
        run.step(Propose(Finish(1))).unwrap().outcome,
        Stopped(Stop::NoProgress)
    );
    assert_eq!(run.remaining().reads, 1);
}

#[test]
fn no_choice_or_read_after_exhaustion_or_scope_violation() {
    for (mut run, action, reason) in [
        (search(0, 1, 1), 1, Stop::DecisionLimit),
        (search(1, 0, 1), 1, Stop::ReadLimit),
        (search(2, 1, 1), 9, Stop::Denied),
    ] {
        let mut calls = 0;
        let result = run
            .execute(
                |_| {
                    calls += 1;
                    Read(action)
                },
                |_| panic!(),
            )
            .unwrap();
        assert_eq!(result, Stopped(reason));
        assert_eq!(calls, u32::from(reason != Stop::DecisionLimit));
        assert!(run.observations().is_empty());
        assert_eq!(run.step(RequestModel), Err(RunError::Closed));
    }
}

#[test]
fn reserved_last_choice_can_receive_a_reply_but_cannot_start_another_turn() {
    let mut run = search(1, 1, 1);
    let request = run.step(RequestModel).unwrap().revision;
    let read = run
        .step(ModelReply {
            request,
            proposal: Some(Read(1)),
        })
        .unwrap();
    assert_eq!(read.intent, Some(Intent::Read(1)));
    let ack = run
        .step(Observed {
            request: read.revision,
            value: true,
        })
        .unwrap();
    assert_eq!(ack.outcome, Stopped(Stop::DecisionLimit));
    assert_eq!(run.observations(), &[(1, true)]);
    assert_eq!(run.step(Propose(Finish(1))), Err(RunError::Closed));
}

#[test]
fn control_events_close_all_active_phases_without_refunds() {
    for (control, stop) in [
        (Cancel, Stop::Cancelled),
        (Deny, Stop::Denied),
        (Deadline, Stop::Deadline),
    ] {
        for first in [
            None,
            Some(RequestModel),
            Some(Propose(Read(1))),
            Some(Propose(Invalid)),
        ] {
            let mut run = search(3, 1, 1);
            if let Some(event) = first {
                let _receipt = run.step(event).unwrap();
            }
            let remaining = run.remaining();
            let receipt = run.step(control.clone()).unwrap();
            assert_eq!(receipt.outcome, Stopped(stop));
            assert!(receipt.intent.is_none());
            assert_eq!(run.remaining(), remaining);
            assert_eq!(run.step(Propose(Read(2))), Err(RunError::Closed));
        }
    }
}

#[test]
fn replaying_the_same_stream_produces_identical_receipts() {
    let events = [
        RequestModel,
        ModelReply {
            request: 1,
            proposal: Some(Read(2)),
        },
        Observed {
            request: 2,
            value: true,
        },
        Propose(Finish(2)),
    ];
    let replay = || {
        let mut run = search(2, 1, 1);
        let receipts: Vec<_> = events
            .iter()
            .cloned()
            .enumerate()
            .map(|(i, event)| {
                run.deliver(MessageId(100 + i as u64), Revision(i as u64), event)
                    .unwrap()
            })
            .collect();
        assert_eq!(run.outcome(), &Finished(2));
        let duplicate = run
            .deliver(MessageId(103), Revision(3), Propose(Finish(2)))
            .unwrap();
        assert!(duplicate.duplicate);
        assert_eq!(duplicate.outcome, Finished(2));
        (receipts, run.remaining(), run.observations().to_vec())
    };
    assert_eq!(replay(), replay());
}

#[test]
fn the_same_scope_applies_to_rules_and_model_proposals() {
    for delegated in [false, true] {
        let mut run = search(2, 1, 1);
        let event = if delegated {
            let request = run.step(RequestModel).unwrap().revision;
            ModelReply {
                request,
                proposal: Some(Read(3)),
            }
        } else {
            Propose(Read(3))
        };
        let denied = run.step(event).unwrap();
        assert_eq!(denied.outcome, Stopped(Stop::Denied));
        assert_eq!(denied.intent, None);
        assert_eq!(run.remaining().reads, 1);
    }
}

#[test]
fn configured_goal_checks_must_pass_on_every_path() {
    let minimum = 5;
    let mut run = Run::new(
        Limits {
            decisions: 3,
            reads: 1,
            models: 1,
        },
        ["latency"],
        move |seen: &[(&str, u32)], result: &u32| {
            *result >= minimum && seen.contains(&("latency", *result))
        },
    );
    let request = run.step(Propose(Read("latency"))).unwrap().revision;
    assert_eq!(
        run.step(Observed { request, value: 7 }).unwrap().outcome,
        Ready
    );
    let request = run.step(RequestModel).unwrap().revision;
    let proposal = ModelReply {
        request,
        proposal: Some(Finish(9)),
    };
    assert_eq!(
        run.step(proposal).unwrap().outcome,
        Rejected(Rejection::Unsupported)
    );
    assert_eq!(run.step(Propose(Finish(7))).unwrap().outcome, Finished(7));
}
