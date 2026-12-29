//! Optional file adapter for the choices/1 interoperability profile.
#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]
#![deny(missing_docs)]
use hybrid::model::{MicroUsd, Reservation, Tariff, Tokens};
use hybrid::{Event, Intent, Limits, Outcome, Proposal, Rejection, Run, Stop};
use sha2::{Digest, Sha256};
use std::io::{self, Write};
use std::path::Path;
use std::time::Duration;

#[derive(Clone, Debug, Eq, PartialEq)]
/// Validated token in the choices interchange vocabulary.
pub struct Symbol(String);
impl Symbol {
    /// Accept up to 88 ASCII letters, digits or underscores starting with a letter.
    pub fn new(name: &str) -> io::Result<Self> {
        check(
            name.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
                && name.len() <= 88
                && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_'),
        )?;
        Ok(Self(name.to_owned()))
    }
    /// Borrow the validated token.
    pub fn name(&self) -> &str {
        &self.0
    }
}

/// Observed action and signal pairs in execution order.
pub type Facts = [(Symbol, Symbol)];
/// A proposed read or a final result that can explicitly be absent.
pub type Decision = Proposal<Symbol, Option<Symbol>>;
/// Definition shared by the recorder and the replaying application.
pub struct Program {
    /// Stable program revision used to identify compatible recordings.
    pub version: Symbol,
    /// Instruction supplied to the model.
    pub instruction: String,
    /// Closed set of actions the program permits.
    pub actions: Vec<Symbol>,
    /// Vocabulary of trusted observations.
    pub signals: Vec<Symbol>,
    /// Vocabulary of candidate answers.
    pub results: Vec<Symbol>,
    /// Finite decision, read and model allowances.
    pub limits: Limits,
    /// Maximum spend expressed in millionths of a US dollar.
    pub ceiling: MicroUsd,
    /// Time allowance for the program.
    pub timeout: Duration,
    /// Application predicate that checks a proposed answer against the available facts.
    pub accept: fn(&Facts, &Option<Symbol>) -> bool,
}

fn check(condition: bool) -> io::Result<()> {
    if condition {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "recording mismatch",
        ))
    }
}
fn digest(data: &[u8]) -> String {
    format!("{:x}", Sha256::digest(data))
}

// Wire tuples are private. A missing observation never stands for an observed empty value.
type Header = (String, u32, u32, u64, u64);
type Entry = (String, String, Option<(u32, u32)>, Option<String>, String);
type Wire = (String, String, Option<Header>, Vec<Entry>);
const VERSION: &str = "hybrid/choices/1";
/// Portable record of a choices run. File access is synchronous and belongs outside Tokio
/// workers.
pub struct Recording(Wire);
impl Recording {
    /// Read a file of at most 16 MiB and check the format, canonical representation and digest.
    pub fn load(path: impl AsRef<Path>) -> io::Result<Self> {
        use std::io::Read;
        let mut bytes = Vec::new();
        const CAP: u64 = 16 << 20;
        std::fs::File::open(path)?
            .take(CAP + 1)
            .read_to_end(&mut bytes)?;
        check(bytes.len() as u64 <= CAP)?;
        let mut lines = bytes.split(|&b| b == b'\n');
        let data = lines.next().unwrap_or_default();
        check(
            lines.next() == Some(digest(data).as_bytes())
                && lines.next() == Some(&[][..])
                && lines.next().is_none(),
        )?;
        let wire: Wire = serde_json::from_slice(data)?;
        check(wire.0 == VERSION && serde_json::to_vec(&wire)? == data)?;
        if let Some((name, input, output, _, _)) = &wire.2 {
            check(
                !name.is_empty()
                    && name.len() <= 200
                    && name
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || b"._:/@+-".contains(&c))
                    && *input > 0
                    && *output > 0,
            )?;
        }
        Ok(Self(wire))
    }
    /// Create a new file containing the recording and digest. An existing file is never
    /// overwritten.
    pub fn save(&self, path: impl AsRef<Path>) -> io::Result<()> {
        let data = serde_json::to_vec(&self.0)?;
        let mut file = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(path)?;
        file.write_all(&data)?;
        writeln!(file, "\n{}", digest(&data))
    }
}

/// Result of a recorded or replayed run with budget accounting.
pub struct Report {
    /// Final decision or domain stop.
    pub outcome: Outcome<Option<Symbol>>,
    /// Unspent run limits.
    pub remaining: Limits,
    /// Charges confirmed by reported usage.
    pub confirmed: MicroUsd,
    /// Amounts held for unresolved costs.
    pub held: MicroUsd,
    /// Balance still available for new work.
    pub available: MicroUsd,
    /// Record suitable for saving and subsequent replay.
    pub recording: Recording,
}

fn verdict(outcome: &Outcome<Option<Symbol>>) -> &'static str {
    match outcome {
        Outcome::Finished(_) => "FINISHED",
        Outcome::Ready => "READY",
        Outcome::Waiting => "WAITING",
        Outcome::Rejected(reason) => match reason {
            Rejection::MissingReply => "MISSING_REPLY",
            Rejection::Repeat => "REPEAT",
            Rejection::Unsupported => "UNSUPPORTED",
            Rejection::Invalid => "INVALID",
        },
        Outcome::Stopped(reason) => match reason {
            Stop::Denied => "DENIED",
            Stop::DecisionLimit => "DECISION_LIMIT",
            Stop::ReadLimit => "READ_LIMIT",
            Stop::Deadline => "DEADLINE",
            Stop::Cancelled => "CANCELLED",
            Stop::NoProgress => "NO_PROGRESS",
        },
    }
}
fn encode(choice: &Decision) -> String {
    match choice {
        Proposal::Read(key) => format!("read_{}", key.name()),
        Proposal::Finish(Some(value)) => format!("finish_{}", value.name()),
        Proposal::Finish(None) => "exhausted".into(),
        Proposal::Invalid => "!invalid".into(),
    }
}
fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid choice or observation")
}
fn symbol(items: &[Symbol], name: &str) -> io::Result<Symbol> {
    items
        .iter()
        .find(|item| item.name() == name)
        .cloned()
        .ok_or_else(invalid)
}
// The v1 manifest follows Python json.dumps(ensure_ascii=True).
fn quoted_instruction(text: &str) -> io::Result<String> {
    use std::fmt::Write;
    let mut result = String::new();
    for unit in serde_json::to_string(text)?.encode_utf16() {
        if unit < 127 {
            result.push(unit as u8 as char);
        } else {
            write!(result, "\\u{unit:04x}").expect("writing to a String");
        }
    }
    Ok(result)
}

fn timeout_label(duration: Duration) -> String {
    let seconds = duration.as_secs();
    if seconds == 86400 {
        return "1 day, 0:00:00".to_owned();
    }
    let base = format!(
        "{}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    );
    match duration.subsec_micros() {
        0 => base,
        part => format!("{base}.{part:06}"),
    }
}

impl Program {
    fn identity(&self) -> io::Result<String> {
        check(
            !self.instruction.trim().is_empty()
                && !self.timeout.is_zero()
                && self.timeout.subsec_nanos() % 1000 == 0
                && self.timeout <= Duration::from_secs(86400)
                && !self.results.is_empty(),
        )?;
        for labels in [&self.actions, &self.signals, &self.results] {
            check(
                labels
                    .iter()
                    .enumerate()
                    .all(|(i, name)| !labels[..i].contains(name)),
            )?;
        }
        let menu = self
            .actions
            .iter()
            .map(|key| format!("\"read_{}\"", key.name()))
            .chain(
                self.results
                    .iter()
                    .map(|value| format!("\"finish_{}\"", value.name())),
            )
            .chain(std::iter::once("\"exhausted\"".into()))
            .collect::<Vec<_>>()
            .join(", ");
        let signals = self
            .signals
            .iter()
            .map(|s| format!("\"{}\"", s.name()))
            .collect::<Vec<_>>()
            .join(", ");
        let data = format!(
            "[\"{}\", {}, [{}], [{}], {}, {}, {}, {}, \"{}\"]",
            self.version.name(),
            quoted_instruction(&self.instruction)?,
            menu,
            signals,
            self.limits.decisions,
            self.limits.reads,
            self.limits.models,
            self.ceiling.0,
            timeout_label(self.timeout)
        );
        Ok(digest(data.as_bytes()))
    }
    fn decode(&self, code: &str) -> io::Result<Decision> {
        if let Some(key) = code.strip_prefix("read_") {
            return Ok(Proposal::Read(symbol(&self.actions, key)?));
        }
        if let Some(value) = code.strip_prefix("finish_") {
            return Ok(Proposal::Finish(Some(symbol(&self.results, value)?)));
        }
        match code {
            "exhausted" => Ok(Proposal::Finish(None)),
            "!invalid" => Ok(Proposal::Invalid),
            _ => Err(invalid()),
        }
    }

    /// Produce a portable history from an ordinary deterministic Rust function.
    pub fn record(
        &self,
        mut rule: impl FnMut(&Facts) -> Decision,
        mut read: impl FnMut(&Symbol) -> Symbol,
    ) -> io::Result<Report> {
        self.drive(None, &mut rule, &mut read)
    }

    /// Replay model and rule turns using only stored observations and the acceptance policy.
    pub fn replay(&self, history: &Recording) -> io::Result<Report> {
        self.drive(
            Some(history),
            &mut |_| unreachable!(),
            &mut |_| unreachable!(),
        )
    }

    fn drive(
        &self,
        history: Option<&Recording>,
        rule: &mut dyn FnMut(&Facts) -> Decision,
        read: &mut dyn FnMut(&Symbol) -> Symbol,
    ) -> io::Result<Report> {
        let id = self.identity()?;
        if let Some(log) = history {
            check(log.0 .1 == id)?;
        }
        let profile = history.and_then(|log| log.0 .2.clone());
        let mut run = Run::new(self.limits, self.actions.clone(), self.accept);
        let mut turns = Vec::new();
        let mut balance = self.ceiling;
        let (mut confirmed, mut held) = (MicroUsd(0), MicroUsd(0));
        let mut delegated = profile.is_some();
        while !run.outcome().is_terminal() {
            let previous = history
                .map(|log| log.0 .3.get(turns.len()).ok_or_else(invalid))
                .transpose()?;
            let reservation = profile
                .as_ref()
                .filter(|_| delegated && run.remaining().models > 0)
                .and_then(|(_, input, output, a, b)| {
                    Reservation::new(
                        balance,
                        Tariff {
                            input: MicroUsd(*a),
                            output: MicroUsd(*b),
                        },
                        Tokens {
                            input: *input,
                            output: *output,
                        },
                    )
                });
            let origin = if reservation.is_some() {
                "model"
            } else {
                "rules"
            };
            let code = if let Some(row) = previous {
                check(row.0 == origin)?;
                row.1.clone()
            } else {
                encode(&rule(run.observations()))
            };
            let usage = previous.and_then(|item| item.2);
            let event = if let Some(hold) = reservation {
                let ask = run.step(Event::RequestModel).map_err(io::Error::other)?;
                let cost = hold.settle(usage.map(|(input, output)| Tokens { input, output }));
                balance = cost.remaining;
                if let Some(charge) = cost.charge {
                    confirmed.0 += charge.0;
                } else {
                    held.0 += cost.reserved.0;
                    delegated = false;
                }
                check((code == "!meter-violation") == (usage.is_some() && cost.charge.is_none()))?;
                if code == "!deadline" {
                    check(usage.is_none())?;
                    Event::Deadline
                } else {
                    let proposal = match code.as_str() {
                        "!unavailable" => {
                            check(usage.is_none())?;
                            None
                        }
                        "!meter-violation" => None,
                        _ => Some(self.decode(&code)?),
                    };
                    Event::ModelReply {
                        request: ask.revision,
                        proposal,
                    }
                }
            } else {
                check(usage.is_none())?;
                Event::Propose(self.decode(&code)?)
            };
            let reply = run.step(event).map_err(io::Error::other)?;
            if matches!(reply.outcome, Outcome::Rejected(_)) {
                delegated = false;
            }
            let mut observed = None;
            if let Some(Intent::Read(key)) = reply.intent {
                let signal = if let Some(item) = previous {
                    symbol(&self.signals, item.3.as_deref().ok_or_else(invalid)?)?
                } else {
                    read(&key)
                };
                check(self.signals.contains(&signal))?;
                observed = Some(signal.name().to_owned());
                let _ack = run
                    .step(Event::Observed {
                        request: reply.revision,
                        value: signal,
                    })
                    .map_err(io::Error::other)?;
            }
            let turn = (
                origin.to_string(),
                code,
                usage,
                observed,
                verdict(run.outcome()).to_string(),
            );
            if let Some(item) = previous {
                check(*item == turn)?;
            }
            turns.push(turn);
        }
        if let Some(log) = history {
            check(turns.len() == log.0 .3.len())?;
        }
        Ok(Report {
            outcome: run.outcome().clone(),
            remaining: run.remaining(),
            confirmed,
            held,
            available: balance,
            recording: Recording((VERSION.into(), id, profile, turns)),
        })
    }
}
impl Report {
    /// Return the stable interchange label describing this outcome.
    pub fn status(&self) -> &'static str {
        verdict(&self.outcome)
    }
}
