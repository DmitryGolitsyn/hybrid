//! Six routes for one pinned SQL snapshot with a previously established P95_DOUBLED.
use hybrid::coordination::{coordinate, Bounds, Fact, Policy, Role, Stage, Verdict, View};
use hybrid::{Limits, Outcome, Proposal, Run, RunError, Stop};
use Proposal::{Finish, Read};
use Section::{Deploy, Plans, Waits};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Section {
    Plans,
    Waits,
    Deploy,
}
const ALL: [Section; 3] = [Plans, Waits, Deploy];
type Signal = Option<bool>;
type Evidence = (Section, Signal);
type Board<'a> = View<'a, Section, Signal>;
type Choice = Proposal<Section, Option<Section>>;
type Person = Role<'static, Section, Signal, Option<Section>>;
type Group = Stage<'static, Section, Signal, Option<Section>>;

fn name(key: Section) -> &'static str {
    match key {
        Plans => "plans",
        Waits => "waits",
        Deploy => "deploy",
    }
}

fn supported(seen: &[Evidence], result: &Option<Section>) -> bool {
    match result {
        Some(key) => seen.contains(&(*key, Some(true))),
        None => seen.len() == ALL.len() && !seen.iter().any(|(_, signal)| *signal == Some(true)),
    }
}

fn relevant(key: &Section, seen: &[Evidence]) -> Verdict {
    if *key == Deploy
        && ![Plans, Waits]
            .iter()
            .all(|key| seen.iter().any(|(k, _)| k == key))
    {
        Verdict::OffTopic
    } else {
        Verdict::Relevant
    }
}

fn conclude(seen: &[Evidence]) -> Option<Choice> {
    if let Some((key, _)) = seen.iter().find(|(_, value)| *value == Some(true)) {
        return Some(Finish(Some(*key)));
    }
    (seen.len() == ALL.len()).then_some(Finish(None))
}

fn probe(key: Section) -> Person {
    Person::new(name(key), move |_| Some(Read(key))).reads([key])
}

fn critic() -> Person {
    Person::new("critic", |view| conclude(view.seen)).can_finish()
}

fn choose(seen: &[Evidence], order: [Section; 3]) -> Option<Choice> {
    conclude(seen).or_else(|| {
        order
            .into_iter()
            .find(|key| !seen.iter().any(|(k, _)| k == key))
            .map(Read)
    })
}

fn diagnostician() -> Person {
    // Deterministic stand-in for a delegated model step.
    Person::new("agent", |view| choose(view.seen, [Waits, Plans, Deploy]))
        .reads(ALL)
        .can_finish()
        .model()
}

fn specialist(key: Section) -> Person {
    Person::new(name(key), move |view| {
        if view.seen.iter().any(|(k, _)| *k == key) || conclude(view.seen).is_some() {
            None
        } else {
            Some(Read(key))
        }
    })
    .reads([key])
}

fn triage(view: Board<'_>) -> Option<Choice> {
    conclude(view.seen).or_else(|| {
        (view.seen.contains(&(Plans, None)) && !view.seen.iter().any(|(key, _)| *key == Waits))
            .then_some(Read(Waits))
    })
}

fn on_waits(view: Board<'_>) -> Option<Choice> {
    (matches!(view.event, Some(Fact::Checked(Waits, _))) && conclude(view.seen).is_none())
        .then_some(Read(Deploy))
}

fn on_plans(view: Board<'_>) -> Option<Choice> {
    matches!(view.event, Some(Fact::Checked(Plans, Some(false)))).then_some(Read(Waits))
}

fn release_specialist(view: Board<'_>) -> Option<Choice> {
    (view.seen.contains(&(Waits, Some(false))) && !view.seen.iter().any(|(key, _)| *key == Deploy))
        .then_some(Read(Deploy))
}

fn arrangements() -> Vec<(&'static str, Vec<Group>)> {
    vec![
        (
            "pipeline",
            vec![Group::pipeline(vec![
                probe(Plans),
                probe(Waits),
                probe(Deploy),
                critic(),
            ])],
        ),
        (
            "orchestration",
            vec![Group::orchestrate(
                Person::new("lead", |view| choose(view.seen, ALL))
                    .reads(ALL)
                    .can_finish(),
            )],
        ),
        (
            "choreography",
            vec![Group::reactions(
                vec![probe(Plans), probe(Waits)],
                vec![critic(), Person::new("release", on_waits).reads([Deploy])],
            )],
        ),
        ("agent", vec![Group::agent(diagnostician())]),
        (
            "team",
            vec![Group::team(vec![
                specialist(Waits),
                specialist(Plans),
                specialist(Deploy),
                critic(),
            ])],
        ),
        (
            "hybrid",
            vec![
                Group::pipeline(vec![probe(Plans)]),
                Group::orchestrate(Person::new("triage", triage).reads([Waits]).can_finish()),
                Group::reactions(vec![], vec![Person::new("locks", on_plans).reads([Waits])]),
                Group::team(vec![
                    Person::new("deploy", release_specialist).reads([Deploy]),
                    diagnostician(),
                ]),
            ],
        ),
    ]
}

fn demo(signals: [Signal; 3], limits: Limits, prefix: &str) -> Result<(), RunError> {
    for (mode, stages) in arrangements() {
        let run = Run::new(limits, ALL, supported);
        let report = coordinate(
            run,
            stages,
            |key| signals[key as usize],
            Policy {
                bounds: Bounds::default(),
                judge: Some(&mut relevant),
                control: &mut || None,
            },
        )?;
        let result = match report.outcome {
            Outcome::Finished(Some(Plans)) => "PLAN_CHANGED",
            Outcome::Finished(Some(Waits)) => "LOCK_WAITS",
            Outcome::Finished(Some(Deploy)) => "DEPLOY_CORRELATED",
            Outcome::Finished(None) => "exhausted",
            Outcome::Stopped(Stop::DecisionLimit) => "decision-limit",
            Outcome::Stopped(Stop::ReadLimit) => "read-limit",
            _ => return Err(RunError::UnexpectedEvent),
        };
        let path = report
            .seen
            .iter()
            .map(|(key, _)| name(*key))
            .collect::<Vec<_>>()
            .join(",");
        let turns = report.turns.join(",");
        let left = report.remaining;
        println!("{prefix}{mode} P95_DOUBLED {result} path={} decisions={} models={} reads={} turns={} deliveries={} reviews={}",
            if path.is_empty(){"-"}else{&path},limits.decisions-left.decisions, limits.models-left.models,limits.reads-left.reads,
            if turns.is_empty(){"-"}else{&turns},report.deliveries,report.reviews);
    }
    Ok(())
}

fn main() -> Result<(), RunError> {
    if std::env::args().nth(1).as_deref() == Some("--matrix") {
        let values = [Some(false), Some(true), None];
        for decisions in 0..=4 {
            for reads in 0..=3 {
                for index in 0..27 {
                    let snapshot = [values[index / 9], values[index / 3 % 3], values[index % 3]];
                    demo(
                        snapshot,
                        Limits {
                            decisions,
                            reads,
                            models: 4,
                        },
                        &format!("{decisions}-{reads}-{index}-"),
                    )?;
                }
            }
        }
        Ok(())
    } else {
        demo(
            [Some(false), Some(true), None],
            Limits {
                decisions: 4,
                reads: 3,
                models: 4,
            },
            "",
        )
    }
}
