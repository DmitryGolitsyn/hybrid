//! Optional v1 → v2 migration for the co-located Memory example.
//! Run schema changes in an exclusive maintenance window. Never delete deduplication keys.
use crate::{Error, Result};
use postgres::Client;
use std::{num::NonZeroU32, time::Duration};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
/// Target layout for the optional archive migration.
pub enum Schema {
    /// Keep the original live schema.
    Original,
    /// Enable storage of completed histories in the archive schema.
    WithArchive,
}

/// A transactional, reversible migration, serialized across migration runners.
pub fn migrate(db: &mut Client, target: Schema) -> Result<()> {
    let mut tx = db.transaction()?;
    tx.batch_execute("SET LOCAL lock_timeout='5s'; SELECT pg_advisory_xact_lock(7642018)")?;
    let installed: bool = tx
        .query_one(
            "SELECT to_regclass('hybrid_archive_v2.receipts') IS NOT NULL",
            &[],
        )?
        .try_get(0)?;
    match (installed, target) {
        (false, Schema::WithArchive) => tx.batch_execute(include_str!("../sql/upgrade.sql"))?,
        (true, Schema::Original) => tx.batch_execute(include_str!("../sql/rollback.sql"))?,
        _ => (),
    }
    tx.commit()?;
    Ok(())
}

#[derive(Clone, Copy, Debug)]
/// Minimum age and transaction size for an archive pass.
pub struct Retention {
    /// Minimum age of the final journal entry. Round fractional seconds up.
    pub live_for: Duration,
    /// Maximum number of operations to move per transaction.
    pub batch: NonZeroU32,
}
/// Move complete histories in one transaction. Copy receipts, leaving originals in place.
pub fn archive(db: &mut Client, policy: Retention) -> Result<u64> {
    let age = policy
        .live_for
        .as_secs()
        .checked_add(u64::from(policy.live_for.subsec_nanos() != 0))
        .and_then(|v| i64::try_from(v).ok())
        .ok_or(Error::Invalid)?;
    let limit = i64::from(policy.batch.get());
    let row = db.query_one(include_str!("../sql/archive.sql"), &[&age, &limit])?;
    u64::try_from(row.try_get::<_, i64>(0)?).map_err(|_| Error::Invalid)
}
