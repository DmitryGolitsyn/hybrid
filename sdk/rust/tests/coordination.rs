use hybrid::coordination::{
    coordinate, Bounds, Control, Exhausted, Fact, Halt, Policy, Role, Stage, Verdict,
};
use hybrid::{Limits, Outcome, Proposal, Run, Stop};

fn search() -> Run<u8, bool, u8> {
    Run::new(
        Limits {
            decisions: 6,
            reads: 3,
            models: 2,
        },
        [1, 2, 3],
        |seen, result| seen.contains(&(*result, true)),
    )
}

type Member = Role<'static, u8, bool, u8>;
fn probe(key: u8) -> Member {
    Member::new(if key == 1 { "one" } else { "two" }, move |_| {
        Some(Proposal::Read(key))
    })
    .reads([key])
}

#[test]
fn idle_round_closes_instead_of_waiting_forever() {
    let result = coordinate(
        search(),
        vec![Stage::team(vec![
            Member::new("left", |_| None),
            Member::new("right", |_| None),
        ])],
        |_| panic!(),
        Policy {
            bounds: Bounds::default(),
            control: &mut || None,
            judge: None,
        },
    )
    .unwrap();
    assert_eq!(result.halt, Some(Halt::Idle));
    assert_eq!(result.turns, ["left", "right"]);
    assert_eq!(result.outcome, Outcome::Stopped(Stop::Cancelled));
}

#[test]
fn rejected_ideas_cannot_escape_by_changing_mode() {
    let critic = || Member::new("critic", |_| Some(Proposal::Finish(2))).can_finish();
    let result = coordinate(
        search(),
        vec![Stage::pipeline(vec![critic()]), Stage::agent(critic())],
        |_| panic!(),
        Policy {
            bounds: Bounds::default(),
            control: &mut || None,
            judge: None,
        },
    )
    .unwrap();
    assert_eq!(result.outcome, Outcome::Stopped(Stop::NoProgress));
    assert_eq!(
        result.remaining,
        Limits {
            decisions: 4,
            reads: 3,
            models: 1
        }
    );
}

#[test]
fn blocked_role_never_reaches_judge_or_reader() {
    for member in [
        Member::new("restricted", |_| Some(Proposal::Read(2))).reads([1]),
        Member::new("cannot-finish", |_| Some(Proposal::Finish(2))),
        Member::new("outside", |_| Some(Proposal::Read(4))).reads([4]),
    ] {
        let result = coordinate(
            search(),
            vec![Stage::team(vec![member])],
            |_| panic!(),
            Policy {
                bounds: Bounds::default(),
                control: &mut || None,
                judge: Some(&mut |_, _| panic!()),
            },
        )
        .unwrap();
        assert_eq!(result.outcome, Outcome::Stopped(Stop::Denied));
        assert_eq!(result.remaining.decisions, 5);
    }
}

#[test]
fn no_work_on_unfavourable_judgment() {
    for (verdict, halt) in [
        (Verdict::OffTopic, Halt::OffTopic),
        (Verdict::Uncertain, Halt::Uncertain),
    ] {
        let result = coordinate(
            search(),
            vec![Stage::pipeline(vec![probe(1)])],
            |_| panic!(),
            Policy {
                bounds: Bounds::default(),
                control: &mut || None,
                judge: Some(&mut |_, _| verdict),
            },
        )
        .unwrap();
        assert_eq!(result.halt, Some(halt));
        assert_eq!(result.reviews, 1);
        assert!(result.seen.is_empty());
    }
}

#[test]
fn shared_bounds_survive_composition() {
    for (bounds, reason) in [
        (
            Bounds {
                turns: 1,
                ..Default::default()
            },
            Exhausted::Turns,
        ),
        (
            Bounds {
                fanout: 1,
                ..Default::default()
            },
            Exhausted::Fanout,
        ),
        (
            Bounds {
                deliveries: 0,
                ..Default::default()
            },
            Exhausted::Deliveries,
        ),
        (
            Bounds {
                reviews: 1,
                ..Default::default()
            },
            Exhausted::Reviews,
        ),
    ] {
        let result = coordinate(
            search(),
            vec![
                Stage::pipeline(vec![probe(1)]),
                Stage::reactions(vec![probe(2), Member::new("silent", |_| None)], vec![]),
            ],
            |key| {
                assert_eq!(key, 1);
                true
            },
            Policy {
                bounds,
                control: &mut || None,
                judge: Some(&mut |_, _| Verdict::Relevant),
            },
        )
        .unwrap();
        assert_eq!(result.halt, Some(Halt::Limit(reason)));
        assert_eq!(result.seen, [(1, true)]);
    }
}

#[test]
fn observation_delivery_is_projected_and_not_repeated() {
    let mut count = 0;
    let watcher = Role::new("watch", |view| {
        assert_eq!(view.seen, &[(2, true)]);
        assert_eq!(view.event, Some(Fact::Checked(2, true)));
        count += 1;
        None
    })
    .visible([2]);
    let result = coordinate(
        search(),
        vec![
            Stage::pipeline(vec![probe(1), probe(2)]),
            Stage::reactions(vec![], vec![watcher]),
        ],
        |_| true,
        Policy {
            bounds: Bounds::default(),
            control: &mut || None,
            judge: None,
        },
    )
    .unwrap();
    assert_eq!(count, 1);
    assert_eq!(result.deliveries, 2);
}

#[test]
fn late_values_are_not_accepted() {
    let expired = std::cell::Cell::new(false);
    let result = coordinate(
        search(),
        vec![Stage::pipeline(vec![probe(1)])],
        |_| {
            expired.set(true);
            true
        },
        Policy {
            bounds: Bounds::default(),
            control: &mut || expired.get().then_some(Control::Deadline),
            judge: None,
        },
    )
    .unwrap();
    assert!(result.seen.is_empty());
    assert_eq!(result.outcome, Outcome::Stopped(Stop::Deadline));
}
