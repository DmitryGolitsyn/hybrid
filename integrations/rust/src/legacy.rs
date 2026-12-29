//! Offline importer for consistent Go v1 Memory snapshots. The original files stay untouched.
use crate::{
    memory::{Language, Preference},
    wire, Error, Event, Owner, Phase, Receipt, Result, State, Version,
};
use postgres::Client;
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, fs, path::PathBuf, time::SystemTime};

/// Include every non-empty partition or the single journal file, and the paired recipient file.
pub struct Snapshot {
    /// All nonempty journal partitions belonging to the snapshot.
    pub journals: Vec<PathBuf>,
    /// Matching recipient snapshot containing receipts and current preferences.
    pub recipient: PathBuf,
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct Ledger {
    operations: Vec<Record>,
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct Record {
    state: State<Preference>,
    events: Vec<Entry>,
    queued: bool,
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct Entry {
    revision: i64,
    event: i16,
    #[serde(with = "wire::phase")]
    phase: Phase,
    #[serde(with = "wire::timestamp")]
    at: SystemTime,
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct Database {
    preferences: Option<Vec<Value>>,
    receipts: Option<Vec<Receipt<Preference>>>,
}
#[derive(Serialize, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct Value {
    owner: Owner,
    language: Language,
    version: Version,
}

impl Record {
    fn check(&self, receipt: Option<&Receipt<Preference>>) -> Result<()> {
        let state = &self.state;
        let mut phase = Phase::Proposed;
        let mut cancelled = false;
        let mut evidenced = false;
        for (index, entry) in self.events.iter().enumerate() {
            if entry.revision != index as i64 {
                return Err(Error::Invalid);
            }
            if index == 0 {
                if entry.event != 0 || entry.phase != phase {
                    return Err(Error::Invalid);
                }
                continue;
            }
            let event = [
                Event::Approve,
                Event::Claim,
                Event::Block,
                Event::Lost,
                Event::Missing,
                Event::Applied,
                Event::Conflict,
                Event::Denied,
                Event::Cancel,
            ]
            .into_iter()
            .find(|e| wire::event(*e) == entry.event)
            .ok_or(Error::Invalid)?;
            if event == Event::Cancel {
                if cancelled {
                    return Err(Error::Invalid);
                }
                cancelled = true;
            }
            if matches!(event, Event::Applied | Event::Conflict | Event::Denied) {
                if receipt.ok_or(Error::Invalid)?.verify(&state.command)? != event {
                    return Err(Error::Mismatch);
                }
                evidenced = true;
            }
            phase = phase.transition(event).ok_or(Error::Invalid)?.phase;
            if phase != entry.phase {
                return Err(Error::Invalid);
            }
        }
        if self.events.is_empty()
            || state.revision != self.events.len() as i64 - 1
            || state.phase != phase
            || state.cancellation != u8::from(cancelled)
            || self.queued != (phase == Phase::Ready)
            || evidenced != state.receipt.is_some()
            || (evidenced && state.receipt.as_ref() != receipt)
        {
            return Err(Error::Invalid);
        }
        if let Some(proof) = receipt {
            proof.verify(&state.command)?;
            if !evidenced && !matches!(phase, Phase::Sending | Phase::Unknown | Phase::Review) {
                return Err(Error::Invalid);
            }
        }
        Ok(())
    }
}
/// Import one complete, quiescent snapshot into an empty PostgreSQL v1 schema.
/// Transactional and fail-closed on duplicate keys, missing evidence or inconsistent versions.
pub fn import(db: &mut Client, snapshot: &Snapshot) -> Result<usize> {
    let data: Database = wire::decode(&fs::read(&snapshot.recipient).map_err(Error::Snapshot)?)?;
    let receipts = data.receipts.unwrap_or_default();
    let mut proofs = HashMap::new();
    let mut current: HashMap<&Owner, Value> = HashMap::new();
    for receipt in &receipts {
        let cmd = &receipt.command;
        receipt.verify(cmd)?;
        if proofs
            .insert((cmd.owner.tenant.clone(), cmd.id.clone()), receipt)
            .is_some()
        {
            return Err(Error::Mismatch);
        }
        let previous = current
            .get(&cmd.owner)
            .map_or(Version::INITIAL, |v| v.version);
        match receipt.outcome {
            Phase::Applied if cmd.expected == previous => {
                current.insert(
                    &cmd.owner,
                    Value {
                        owner: cmd.owner.clone(),
                        language: cmd.change.language,
                        version: receipt.version,
                    },
                );
            }
            Phase::Conflict if receipt.version == previous => (),
            Phase::Denied => (),
            _ => return Err(Error::Mismatch),
        }
    }
    let values = data.preferences.unwrap_or_default();
    for value in &values {
        if current.remove(&value.owner).as_ref() != Some(value) {
            return Err(Error::Mismatch);
        }
    }
    if !current.is_empty() || snapshot.journals.is_empty() {
        return Err(Error::Invalid);
    }
    let mut tx = db.transaction()?;
    tx.batch_execute(
        "SET LOCAL lock_timeout='5s'; LOCK TABLE hybrid_v1.operations, hybrid_v1.history,
                      memory_v1.receipt, memory_v1.preference IN ACCESS EXCLUSIVE MODE",
    )?;
    let occupied: bool = tx
        .query_one(
            "SELECT EXISTS(SELECT FROM hybrid_v1.operations)
         OR EXISTS(SELECT FROM memory_v1.receipt)
         OR EXISTS(SELECT FROM memory_v1.preference)
         OR to_regclass('hybrid_archive_v2.receipts') IS NOT NULL",
            &[],
        )?
        .try_get(0)?;
    if occupied {
        return Err(Error::Mismatch);
    }
    let insert_operation=tx.prepare(
        "INSERT INTO hybrid_v1.operations(tenant,operation,subject,revision,phase,document,next_check)
         VALUES($1,$2,$3,$4,$5,$6,CASE WHEN $5::smallint BETWEEN 2 AND 5 THEN clock_timestamp() END)")?;
    let insert_entry = tx.prepare(
        "INSERT INTO hybrid_v1.history(tenant,operation,revision,phase,event,recorded_at)
         VALUES($1,$2,$3,$4,$5,$6)",
    )?;
    let mut count = 0;
    for file in &snapshot.journals {
        let ledger: Ledger = wire::decode(&fs::read(file).map_err(Error::Snapshot)?)?;
        for record in ledger.operations {
            let state = &record.state;
            let cmd = &state.command;
            record.check(proofs.remove(&(cmd.owner.tenant.clone(), cmd.id.clone())))?;
            tx.execute(
                &insert_operation,
                &[
                    &cmd.owner.tenant.0,
                    &cmd.id.0,
                    &cmd.owner.subject.0,
                    &state.revision,
                    &wire::phase::code(state.phase),
                    &wire::encode(state)?,
                ],
            )?;
            for entry in record.events {
                tx.execute(
                    &insert_entry,
                    &[
                        &cmd.owner.tenant.0,
                        &cmd.id.0,
                        &entry.revision,
                        &wire::phase::code(entry.phase),
                        &entry.event,
                        &entry.at,
                    ],
                )?;
            }
            count += 1;
        }
    }
    if !proofs.is_empty() || count == 0 {
        return Err(Error::Invalid);
    }
    for receipt in receipts {
        let cmd = &receipt.command;
        tx.execute(
            "INSERT INTO memory_v1.receipt(tenant,operation,subject,document) VALUES($1,$2,$3,$4)",
            &[
                &cmd.owner.tenant.0,
                &cmd.id.0,
                &cmd.owner.subject.0,
                &wire::encode(&receipt)?,
            ],
        )?;
    }
    for value in values {
        tx.execute(
            "INSERT INTO memory_v1.preference(tenant,subject,language,version) VALUES($1,$2,$3,$4)",
            &[
                &value.owner.tenant.0,
                &value.owner.subject.0,
                &value.language.code(),
                &value.version.0,
            ],
        )?;
    }
    tx.commit()?;
    Ok(count)
}
