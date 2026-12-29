//! Example application port. The framework journal knows nothing about languages.
#[cfg(feature = "blocking")]
use crate::Reply;
#[cfg(any(feature = "runtime", feature = "blocking"))]
use crate::{wire, Authority, Command, Error, Receipt, Result, Version};
#[cfg(feature = "blocking")]
use hybrid::delivery::Recipient;
#[cfg(feature = "blocking")]
use postgres::{Client, GenericClient, Statement};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
/// Service implementation language stored by the example recipient.
pub enum Language {
    /// Prefer a Rust implementation.
    Rust,
    /// Prefer a Go implementation.
    Go,
    /// Prefer a Python implementation.
    Python,
}
#[cfg(any(feature = "runtime", feature = "blocking"))]
impl Language {
    pub(crate) fn code(self) -> &'static str {
        match self {
            Self::Rust => "RUST",
            Self::Go => "GO",
            Self::Python => "PYTHON",
        }
    }
}
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
/// Requested change to the owner's service language.
pub struct Preference {
    /// Language to store if the expected version still matches.
    pub language: Language,
}
#[cfg(feature = "blocking")]
/// Blocking PostgreSQL recipient for the preference example.
pub struct Memory {
    db: Client,
    auth: Authority,
    reserve: Statement,
    initialize: Statement,
    lock: Statement,
    apply: Statement,
}

#[cfg(feature = "blocking")]
/// Install the example recipient tables using a migration connection.
pub fn install(db: &mut Client) -> Result<()> {
    db.batch_execute(include_str!("../sql/memory.sql"))?;
    Ok(())
}
#[cfg(feature = "blocking")]
impl Memory {
    /// Prepare statements for an authority-bound blocking recipient.
    pub fn new(mut db: Client, auth: Authority) -> Result<Self> {
        let reserve = db.prepare(RESERVE)?;
        let initialize = db.prepare(INITIALIZE)?;
        let lock = db.prepare(LOCK)?;
        let apply = db.prepare(include_str!("../sql/apply.sql"))?;
        Ok(Self {
            db,
            auth,
            reserve,
            initialize,
            lock,
            apply,
        })
    }
}
#[cfg(feature = "blocking")]
fn lookup(
    db: &mut impl GenericClient,
    cmd: &Command<Preference>,
) -> Result<Option<Receipt<Preference>>> {
    let Some(row) = db.query_opt(LOOKUP, &[&cmd.owner.tenant.0, &cmd.id.0])? else {
        return Ok(None);
    };
    verify_row(row, cmd)
}
#[cfg(any(feature = "runtime", feature = "blocking"))]
pub(super) fn verify_row(
    row: tokio_postgres::Row,
    cmd: &Command<Preference>,
) -> Result<Option<Receipt<Preference>>> {
    if row.try_get::<_, &str>(0)? != cmd.owner.subject.0 {
        return Err(Error::Access);
    }
    let receipt: Receipt<Preference> = wire::decode(row.try_get(1)?)?;
    receipt.verify(cmd)?;
    Ok(Some(receipt))
}
#[cfg(feature = "blocking")]
impl Recipient<Command<Preference>, Receipt<Preference>, Error> for Memory {
    fn lookup(&mut self, cmd: &Command<Preference>) -> Result<Option<Receipt<Preference>>> {
        self.auth.check(&cmd.owner)?;
        lookup(&mut self.db, cmd)
    }
    fn send(&mut self, cmd: &Command<Preference>) -> Result<Reply<Receipt<Preference>>> {
        self.auth.check(&cmd.owner)?;
        let mut tx = self.db.transaction()?;
        let owner = &cmd.owner;
        let tenant = &owner.tenant.0;
        let subject = &owner.subject.0;
        let key = &cmd.id.0;
        let inserted = tx.execute(&self.reserve, &[tenant, key, subject])?;
        if inserted == 0 {
            let previous = lookup(&mut tx, cmd)?.ok_or(Error::Missing)?;
            return Ok(Reply::Confirmed(previous));
        }
        tx.execute(&self.initialize, &[tenant, subject])?;
        let row = tx.query_one(&self.lock, &[tenant, subject])?;
        let current = Version::try_from(row.try_get::<_, i64>(0)?)?;
        self.auth.check(owner)?;
        let receipt = outcome(&self.auth, cmd, current)?;
        let raw = wire::encode(&receipt)?;
        let updated = if receipt.outcome == crate::Phase::Applied {
            tx.execute(
                &self.apply,
                &[
                    tenant,
                    subject,
                    &cmd.change.language.code(),
                    &receipt.version.0,
                    key,
                    &raw,
                ],
            )?
        } else {
            tx.execute(SAVE, &[tenant, key, &raw])?
        };
        if updated != 1 {
            return Err(Error::Stale);
        }
        tx.commit()?;
        Ok(Reply::Confirmed(receipt))
    }
}

/// Bind both example ports to the same authority, keeping transaction boundaries independent.
#[cfg(feature = "blocking")]
pub fn execution(
    journal: Client,
    recipient: Client,
    auth: Authority,
) -> Result<crate::Execution<Preference, Memory>> {
    let target = Memory::new(recipient, auth.clone())?;
    crate::Execution::new(journal, auth, target)
}

#[cfg(any(feature = "runtime", feature = "blocking"))]
pub(super) fn outcome(
    auth: &Authority,
    cmd: &Command<Preference>,
    current: Version,
) -> Result<Receipt<Preference>> {
    let receipt = if !auth.permits(cmd) {
        Receipt::denied(cmd.clone())
    } else if cmd.expected != current {
        Receipt::conflict(cmd.clone(), current)?
    } else {
        Receipt::applied(cmd.clone())?
    };
    Ok(receipt)
}

#[cfg(feature = "blocking")]
pub(super) const RESERVE: &str = "INSERT INTO memory_v1.receipt(tenant,operation,subject,document)
            VALUES($1,$2,$3,''::bytea) ON CONFLICT DO NOTHING";

#[cfg(any(feature = "runtime", feature = "blocking"))]
pub(super) const INITIALIZE: &str = "INSERT INTO memory_v1.preference(tenant,subject,version)
            VALUES($1,$2,0) ON CONFLICT DO NOTHING";

#[cfg(any(feature = "runtime", feature = "blocking"))]
pub(super) const LOCK: &str =
    "SELECT version FROM memory_v1.preference WHERE tenant=$1 AND subject=$2 FOR UPDATE";

#[cfg(any(feature = "runtime", feature = "blocking"))]
pub(super) const LOOKUP: &str =
    "SELECT subject,document FROM memory_v1.receipt WHERE tenant=$1 AND operation=$2";

#[cfg(any(feature = "runtime", feature = "blocking"))]
pub(super) const SAVE: &str =
    "UPDATE memory_v1.receipt SET document=$3 WHERE tenant=$1 AND operation=$2";
