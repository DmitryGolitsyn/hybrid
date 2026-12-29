//! SQL application. The input snapshot already establishes P95_DOUBLED (100 -> 250 ms).
use hybrid::{Event, Intent, Limits, Outcome, Proposal, Run, Stop};
use std::error::Error;
use Proposal::{Finish, Invalid, Read};
use Section::{Deploy, Plans, Waits};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Section {
    Plans,
    Waits,
    Deploy,
}
const SECTIONS: [Section; 3] = [Plans, Waits, Deploy];
type Evidence = (Section, Option<bool>);
type Choice = Proposal<Section, Option<Section>>;

fn supported(seen: &[Evidence], hypothesis: &Option<Section>) -> bool {
    match hypothesis {
        Some(section) => seen.contains(&(*section, Some(true))),
        None => {
            seen.len() == SECTIONS.len() && !seen.iter().any(|(_, signal)| *signal == Some(true))
        }
    }
}

fn rules(seen: &[Evidence]) -> Choice {
    if let Some((section, _)) = seen.iter().find(|(_, value)| *value == Some(true)) {
        return Finish(Some(*section));
    }
    SECTIONS
        .into_iter()
        .find(|key| !seen.iter().any(|(section, _)| section == key))
        .map_or(Finish(None), Read)
}

fn diagnose(
    signals: [Option<bool>; 3],
    limits: Limits,
    replies: Vec<Option<Choice>>,
) -> Result<String, Box<dyn Error>> {
    let mut run = Run::new(limits, SECTIONS, supported);
    let read = |key: Section| signals[key as usize];

    // Consume recorded model turns. No provider, network or prompt is involved.
    for proposal in replies {
        if run.outcome().is_terminal() {
            break;
        }
        let ask = run.step(Event::RequestModel)?;
        let reply = run.step(Event::ModelReply {
            request: ask.revision,
            proposal,
        })?;
        if let Some(Intent::Read(key)) = reply.intent {
            let _ack = run.step(Event::Observed {
                request: reply.revision,
                value: read(key),
            })?;
        }
    }

    // Ordinary functions take over the same run, even after a lost reply.
    let outcome = run.execute(rules, read)?;
    let left = run.remaining();
    let result = match outcome {
        Outcome::Finished(Some(Plans)) => "PLAN_CHANGED",
        Outcome::Finished(Some(Waits)) => "LOCK_WAITS",
        Outcome::Finished(Some(Deploy)) => "DEPLOY_CORRELATED",
        Outcome::Finished(None) => "exhausted",
        Outcome::Stopped(Stop::NoProgress) => "no-progress",
        Outcome::Stopped(Stop::DecisionLimit) => "decision-limit",
        Outcome::Stopped(Stop::ReadLimit) => "tool-limit",
        Outcome::Stopped(Stop::Denied) => return Err("access denied".into()),
        Outcome::Stopped(Stop::Cancelled) => return Err("cancelled".into()),
        Outcome::Stopped(Stop::Deadline) => return Err("deadline reached".into()),
        Outcome::Ready | Outcome::Rejected(_) | Outcome::Waiting => {
            return Err("local search returned a non-terminal result".into());
        }
    };
    Ok(format!(
        "P95_DOUBLED {result} decisions={} models={} reads={}",
        limits.decisions - left.decisions,
        limits.models - left.models,
        limits.reads - left.reads
    ))
}

fn main() -> Result<(), Box<dyn Error>> {
    let sample = [Some(false), Some(true), None];
    let local = Limits {
        decisions: 4,
        reads: 3,
        models: 0,
    };
    let model = Limits { models: 4, ..local };
    let hybrid = Limits {
        decisions: 4,
        reads: 1,
        models: 2,
    };
    let cases = [
        ("rules", local, vec![]),
        (
            "model",
            model,
            vec![
                Some(Read(Plans)),
                Some(Read(Waits)),
                Some(Finish(Some(Waits))),
            ],
        ),
        ("hybrid", hybrid, vec![Some(Read(Waits)), None]),
        (
            "unsupported",
            model,
            vec![Some(Finish(Some(Plans))), Some(Invalid)],
        ),
    ];
    for (name, limits, replies) in cases {
        println!("{name} {}", diagnose(sample, limits, replies)?);
    }
    if std::env::args().nth(1).as_deref() == Some("--matrix") {
        let values = [Some(false), Some(true), None];
        for decisions in 1..=4 {
            for index in 0..27 {
                let snapshot = [values[index / 9], values[index / 3 % 3], values[index % 3]];
                let limits = Limits { decisions, ..local };
                println!(
                    "rules-{decisions}-{index} {}",
                    diagnose(snapshot, limits, vec![])?
                );
            }
        }
    }
    Ok(())
}
