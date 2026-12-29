//! Optional, conservative phase accounting. No transaction spans model I/O.
use super::{Activity, Authority, Error, MemoryPool, OperationId, Result, Scope};
use crate::Access;
use hybrid::model::{Budget, MicroUsd};
use hybrid_runtime::{Decision, RuntimeError};
use std::future::Future;

const RESERVE: &str = "INSERT INTO hybrid_v1.model_hold(tenant,subject,operation,ceiling)
    SELECT tenant,subject,$3,$4 FROM hybrid_v1.model_credit
    WHERE tenant=$1 AND subject=$2
    ON CONFLICT DO NOTHING";
const DEBIT: &str = "UPDATE hybrid_v1.model_credit SET available=available-$3
    WHERE tenant=$1 AND subject=$2 AND available>=$3";
const SETTLE: &str = "UPDATE hybrid_v1.model_hold SET charged=$4
    WHERE tenant=$1 AND subject=$2 AND operation=$3 AND charged IS NULL AND ceiling=$5";
const REFUND: &str = "UPDATE hybrid_v1.model_credit SET available=available+$3
    WHERE tenant=$1 AND subject=$2";
const SPEND: &str = "SELECT ceiling,charged FROM hybrid_v1.model_hold
    WHERE tenant=$1 AND subject=$2 AND operation=$3";

#[derive(Clone)]
/// Owner-bound adapter for reserving a model phase before provider I/O.
pub struct ModelLedger {
    pool: MemoryPool,
    auth: Authority,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
/// Current accounting state of a single model operation.
pub enum ModelSpend {
    /// The ceiling is reserved and settlement is still unconfirmed.
    Held(MicroUsd),
    /// The recorded charge is final for this operation.
    Settled(MicroUsd),
}

impl MemoryPool {
    /// Run separately as the migration owner after the journal migration.
    pub async fn install_ledger(&self, scope: &Scope) -> Result<()> {
        scope
            .attempt(Activity::Task, async {
                let mut connection = self.journal.get().await.map_err(Error::Pool)?;
                let tx = connection.transaction().await?;
                tx.batch_execute(include_str!("../../../sql/credits.sql"))
                    .await?;
                tx.commit().await?;
                Ok(())
            })
            .await
    }
    /// Bind a model ledger to an authority using this pool's journal connections.
    pub fn ledger(&self, auth: Authority) -> ModelLedger {
        ModelLedger {
            pool: self.clone(),
            auth,
        }
    }
}

impl ModelLedger {
    fn check(&self) -> Result<()> {
        if (self.auth.access)() != Access::Write {
            return Err(Error::Access);
        }
        Ok(())
    }
    /// Reserve the whole phase before any call. The trusted closure must use the
    /// supplied budget for exactly one task on this scope. Never retry by changing id.
    /// Missing usage, cancellation and process failure keep the full hold for review.
    pub async fn execute<A, O, T, F>(
        &self,
        scope: &Scope,
        id: &OperationId,
        budget: Budget,
        dispatch: impl FnOnce(Budget) -> F,
    ) -> Result<Decision<A, O, T>>
    where
        F: Future<Output = std::result::Result<Decision<A, O, T>, RuntimeError>>,
    {
        let cap = i64::try_from(budget.ceiling.0).map_err(|_| Error::Invalid)?;
        if cap <= 0
            || budget
                .tariff
                .quote(budget.limit)
                .is_none_or(|amount| amount > budget.ceiling)
        {
            return Err(Error::Invalid);
        }
        let owner = &self.auth.owner;
        let (tenant, subject, operation) = (&owner.tenant.0, &owner.subject.0, &id.0);
        scope
            .attempt(Activity::Task, async {
                self.check()?;
                let mut connection = self.pool.journal.get().await.map_err(Error::Pool)?;
                let tx = connection.transaction().await?;
                let inserted = tx
                    .execute(RESERVE, &[tenant, subject, operation, &cap])
                    .await?;
                if inserted != 1 {
                    return Err(Error::Stale);
                }
                let debited = tx.execute(DEBIT, &[tenant, subject, &cap]).await?;
                if debited != 1 {
                    return Err(Error::Access);
                }
                scope.remaining()?;
                self.check()?;
                tx.commit().await?;
                Ok::<_, Error>(())
            })
            .await?;
        self.check()?;
        let limit = scope.remaining()?;
        let result = tokio::time::timeout(limit, dispatch(budget))
            .await
            .map_err(|_| RuntimeError::Deadline)??;
        let mut charge = 0_i64;
        for turn in &result.turns {
            let Some(amount) = turn.settlement.charge else {
                return Ok(result);
            };
            let amount = i64::try_from(amount.0).map_err(|_| Error::Invalid)?;
            charge = charge
                .checked_add(amount)
                .filter(|v| *v <= cap)
                .ok_or(Error::Invalid)?;
        }
        scope
            .attempt(Activity::Task, async {
                let mut connection = self.pool.journal.get().await.map_err(Error::Pool)?;
                let tx = connection.transaction().await?;
                let n = tx
                    .execute(SETTLE, &[tenant, subject, operation, &charge, &cap])
                    .await?;
                if n != 1 {
                    return Err(Error::Stale);
                }
                let n = tx
                    .execute(REFUND, &[tenant, subject, &(cap - charge)])
                    .await?;
                if n != 1 {
                    return Err(Error::Missing);
                }
                scope.remaining()?;
                self.check()?;
                tx.commit().await?;
                Ok::<_, Error>(())
            })
            .await?;
        Ok(result)
    }
    /// Read-only reconciliation. No entry means no durable permission to send was committed.
    pub async fn spend(&self, scope: &Scope, id: &OperationId) -> Result<Option<ModelSpend>> {
        scope
            .attempt(Activity::Inspect, async {
                let owner = &self.auth.owner;
                self.auth.check(owner)?;
                let db = self.pool.journal.get().await.map_err(Error::Pool)?;
                let row = db
                    .query_opt(SPEND, &[&owner.tenant.0, &owner.subject.0, &id.0])
                    .await?;
                self.auth.check(owner)?;
                row.map(|row| {
                    let held: i64 = row.try_get(0)?;
                    let charged: Option<i64> = row.try_get(1)?;
                    Ok(match charged {
                        Some(value) => ModelSpend::Settled(MicroUsd(value as u64)),
                        None => ModelSpend::Held(MicroUsd(held as u64)),
                    })
                })
                .transpose()
            })
            .await
    }
}
