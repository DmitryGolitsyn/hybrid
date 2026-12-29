use hybrid::{model::MicroUsd, Limits, Outcome, Proposal};
use hybrid_recording::{Facts, Program, Recording, Symbol};
use std::{io, time::Duration};
fn label(name: &str) -> Symbol {
    Symbol::new(name).expect("constant symbol")
}
fn sql() -> Program {
    Program {
        version: label("sql_v1"),
        instruction: concat!(
            "SQL p95 doubled. If WAITS=PRESENT choose finish_WAITS. ",
            "If no observations choose read_WAITS to inspect locks. ",
            "Never finish without PRESENT evidence."
        )
        .into(),
        actions: ["PLANS", "WAITS", "DEPLOY"].map(label).to_vec(),
        results: ["PLANS", "WAITS", "DEPLOY"].map(label).to_vec(),
        signals: ["ABSENT", "PRESENT", "UNAVAILABLE"].map(label).to_vec(),
        limits: Limits {
            decisions: 5,
            reads: 3,
            models: 2,
        },
        ceiling: MicroUsd(0),
        timeout: Duration::from_secs(10),
        accept: |seen: &Facts, result| match result {
            Some(key) => seen.contains(&(key.clone(), label("PRESENT"))),
            None => seen.len() == 3 && !seen.iter().any(|(_, v)| v.name() == "PRESENT"),
        },
    }
}

fn memory() -> Program {
    Program {
        version: label("new_services_v1"),
        instruction: concat!(
            "Extract the requested language from this message: ",
            "'For new services please use Go.' Choose finish_LANGUAGE."
        )
        .into(),
        actions: vec![],
        signals: vec![],
        results: ["GO", "RUST", "PYTHON"].map(label).to_vec(),
        limits: Limits {
            decisions: 2,
            reads: 0,
            models: 1,
        },
        ceiling: MicroUsd(0),
        timeout: Duration::from_secs(10),
        accept: |_, value| *value == Some(label("GO")),
    }
}

fn main() -> io::Result<()> {
    let mut args = std::env::args().skip(1);
    let task = args.next().unwrap_or_default();
    let mut plan = match task.as_str() {
        "sql" => sql(),
        "sql-ru" => Program {
            instruction: "Проверить 🔍".into(),
            timeout: Duration::from_millis(1250),
            ..sql()
        },
        "memory" => memory(),
        _ => return Err(io::Error::other("expected sql, sql-ru or memory")),
    };
    let mode = args.next().unwrap_or_default();
    let path = args.next().ok_or(io::Error::other("missing path"))?;
    if let Some(ceiling) = args.next() {
        plan.ceiling = MicroUsd(ceiling.parse().map_err(io::Error::other)?);
    }
    let report = match mode.as_str() {
        "replay" => plan.replay(&Recording::load(path)?)?,
        "record" => {
            let live = plan.record(
                |seen| {
                    if task == "memory" {
                        return Proposal::Finish(Some(label("GO")));
                    }
                    if let Some((key, _)) = seen.iter().find(|(_, value)| value.name() == "PRESENT")
                    {
                        return Proposal::Finish(Some(key.clone()));
                    }
                    plan.actions
                        .get(seen.len())
                        .cloned()
                        .map_or(Proposal::Finish(None), Proposal::Read)
                },
                |action| {
                    label(match action.name() {
                        "PLANS" => "ABSENT",
                        "WAITS" => "PRESENT",
                        _ => "UNAVAILABLE",
                    })
                },
            )?;
            live.recording.save(path)?;
            live
        }
        _ => return Err(io::Error::other("expected record or replay")),
    };
    let value = match &report.outcome {
        Outcome::Finished(Some(value)) => value.name(),
        _ => "-",
    };
    let left = report.remaining;
    println!(
        "{} {} {} {} {} {} {} {}",
        report.status(),
        value,
        left.decisions,
        left.reads,
        left.models,
        report.confirmed.0,
        report.held.0,
        report.available.0
    );
    Ok(())
}
