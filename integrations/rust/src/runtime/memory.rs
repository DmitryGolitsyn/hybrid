//! Async PostgreSQL preference adapter. Same transaction and receipt format as sync Memory.
use super::{start_write, Recipient, Scope, Worker};
use crate::memory::{outcome, verify_row, Preference, INITIALIZE, LOCK, LOOKUP, SAVE};
use crate::{wire, Authority, Command, Error, Receipt, Reply, Result, Version};
use tokio_postgres::{Client, GenericClient, Statement};
/// Async preference recipient owning one database connection or pool lease.
pub struct Memory {
    db: super::Connection,
    auth: Authority,
    reserve: Statement,
    initialize: Statement,
    lock: Statement,
    apply: Statement,
}

impl Memory {
    /// Prepare the recipient on a dedicated client. The caller drives its connection future.
    pub async fn new(db: Client, auth: Authority) -> Result<Self> {
        Self::open(super::Connection::Owned(db), auth).await
    }
    pub(super) async fn open(db: super::Connection, auth: Authority) -> Result<Self> {
        let (reserve, initialize, lock, apply) = measured!(
            Prepare,
            tokio::try_join!(
                db.prepare(include_str!("../../sql/reserve_locked.sql")),
                db.prepare(INITIALIZE),
                db.prepare(LOCK),
                db.prepare(include_str!("../../sql/apply.sql")),
            )
        )?;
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
async fn lookup(
    db: &impl GenericClient,
    cmd: &Command<Preference>,
) -> Result<Option<Receipt<Preference>>> {
    let Some(row) = db
        .query_opt(LOOKUP, &[&cmd.owner.tenant.0, &cmd.id.0])
        .await?
    else {
        return Ok(None);
    };
    verify_row(row, cmd)
}
impl Recipient<Preference> for Memory {
    async fn lookup(&mut self, cmd: &Command<Preference>) -> Result<Option<Receipt<Preference>>> {
        self.auth.check(&cmd.owner)?;
        lookup(&*self.db, cmd).await
    }
    async fn send(
        &mut self,
        cmd: &Command<Preference>,
        scope: &Scope,
    ) -> Result<Reply<Receipt<Preference>>> {
        self.auth.check(&cmd.owner)?;
        let owner = &cmd.owner;
        let tenant = &owner.tenant.0;
        let subject = &owner.subject.0;
        let key = &cmd.id.0;
        // Only a matching locked version may use the proposed receipt. Overflow,
        // refusal and initialization follow the existing outcome path below.
        let candidate = if self.auth.permits(cmd) {
            Receipt::applied(cmd.clone()).ok()
        } else {
            None
        };
        let document = candidate
            .as_ref()
            .map(wire::encode)
            .transpose()?
            .unwrap_or_default();
        let target = candidate.as_ref().map(|r| r.version.value());
        let language = cmd.change.language.code();
        let (tx, limit) = super::begin(&mut self.db, scope).await?;
        let args: &[&(dyn tokio_postgres::types::ToSql + Sync)] =
            &[tenant, key, subject, &document, &language, &target];
        let (_, reserved) = measured!(
            Write,
            tokio::try_join!(biased;
                tx.batch_execute(&limit),
                tx.query_opt(&self.reserve, args)
            )
        )?;
        let Some(row) = reserved else {
            let previous = lookup(&tx, cmd).await?.ok_or(Error::Missing)?;
            return Ok(Reply::Confirmed(previous));
        };
        let receipt = if let Some(applied) = row.try_get::<_, Option<i64>>(1)? {
            let receipt = candidate.ok_or(Error::Stale)?;
            if row.try_get::<_, Option<i64>>(0)? != Some(cmd.expected.value())
                || applied != receipt.version.value()
            {
                return Err(Error::Stale);
            }
            receipt
        } else {
            let version = match row.try_get::<_, Option<i64>>(0)? {
                Some(locked) => locked,
                None => {
                    let identity: &[&(dyn tokio_postgres::types::ToSql + Sync)] =
                        &[tenant, subject];
                    let (_, row) = measured!(
                        Lock,
                        tokio::try_join!(biased;
                            tx.execute(&self.initialize,identity),
                            tx.query_one(&self.lock,identity)
                        )
                    )?;
                    row.try_get(0)?
                }
            };
            let current = Version::try_from(version)?;
            self.auth.check(owner)?;
            let receipt = outcome(&self.auth, cmd, current)?;
            let raw = wire::encode(&receipt)?;
            let updated = measured!(
                Apply,
                if receipt.outcome == crate::Phase::Applied {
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
                    )
                    .await?
                } else {
                    tx.execute(SAVE, &[tenant, key, &raw]).await?
                }
            );
            if updated != 1 {
                return Err(Error::Stale);
            }
            receipt
        };
        scope.remaining()?;
        self.auth.check(owner)?;
        if receipt.outcome == crate::Phase::Applied && !self.auth.permits(cmd) {
            return Err(Error::Access);
        }
        measured!(Commit, tx.commit().await)?;
        Ok(Reply::Confirmed(receipt))
    }
}

/// Bind both example ports to the same authority, keeping transaction boundaries independent.
pub async fn execution(
    journal: Client,
    recipient: Client,
    auth: Authority,
) -> Result<Worker<Preference, Memory>> {
    let target = Memory::new(recipient, auth.clone()).await?;
    Worker::new(journal, auth, target).await
}

use super::{Activity, Scoped};
use crate::{Access, OperationId, Phase};
use serde::{Deserialize, Serialize};
id!(ReviewerId);
id!(TicketId);

/// Evidence of a host-authorized refusal. The host resolves identity, ticket and permissions.
pub struct Review {
    /// Authorized operator responsible for the review.
    pub reviewer: ReviewerId,
    /// Stable reference to the decision in the host's review process.
    pub ticket: TicketId,
}
/// Install once on a co-located Memory database with a migration role.
pub async fn install(db: &mut Client) -> Result<()> {
    let tx = db.transaction().await?;
    tx.batch_execute(concat!(
        include_str!("../../sql/journal.sql"),
        include_str!("../../sql/memory.sql"),
        include_str!("../../sql/runtime.sql")
    ))
    .await?;
    tx.commit().await?;
    Ok(())
}
impl<R> Scoped<'_, Preference, R> {
    /// Return the immutable command for operator inspection, only while review is pending.
    pub async fn pending_review(&self, id: &OperationId) -> Result<Option<Command<Preference>>> {
        self.scope
            .attempt(Activity::Inspect, async {
                let state = self.worker.load(id).await?;
                Ok((state.phase == Phase::Review).then_some(state.command))
            })
            .await
    }
}

impl Scoped<'_, Preference, Memory> {
    /// Resolve uncertain delivery without a new dispatch. First committed receipt wins.
    /// The caller cannot declare success. Refusal and audit are one recipient transaction.
    pub async fn refuse_unconfirmed(
        &mut self,
        id: &OperationId,
        review: &Review,
        authorized: impl Fn(&Review, &Command<Preference>) -> bool,
    ) -> Result<Phase> {
        const DENY: &str = "INSERT INTO memory_v1.receipt(tenant,operation,subject,document)
                VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING";
        const AUDIT: &str = "INSERT INTO memory_v1.review_log(tenant,operation,reviewer,ticket)
                VALUES($1,$2,$3,$4)";
        self.scope
            .attempt(Activity::Review, async {
                let state = self.worker.load(id).await?;
                let cmd = &state.command;
                if state.phase != Phase::Review {
                    return Err(Error::Invalid);
                }
                let owner = &cmd.owner;
                let target = &mut self.worker.recipient;
                let access = || {
                    target.auth.owner == *owner
                        && (target.auth.access)() == Access::Write
                        && (self.worker.auth.access)() == Access::Write
                        && authorized(review, cmd)
                };
                if !access() {
                    return Err(Error::Access);
                }
                let denial = target.db.prepare(DENY).await?;
                let denied = wire::encode(&Receipt::denied(cmd.clone()))?;
                let (tx, inserted) = start_write(
                    &mut target.db,
                    self.scope,
                    &denial,
                    &[&owner.tenant.0, &id.0, &owner.subject.0, &denied],
                )
                .await?;
                if inserted == 1 {
                    tx.execute(
                        AUDIT,
                        &[&owner.tenant.0, &id.0, &review.reviewer.0, &review.ticket.0],
                    )
                    .await?;
                }
                if !access() {
                    return Err(Error::Access);
                }
                self.scope.remaining()?;
                tx.commit().await?;
                self.worker.resume(self.scope, state).await
            })
            .await
    }
}
