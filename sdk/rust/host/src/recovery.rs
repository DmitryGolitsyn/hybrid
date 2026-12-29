//! Durable, sequential workflow steps. Use an application-authorized namespace and
//! stable, versioned IDs. A reserved but unresolved effect is never repeated.
//! Run SCHEMA as a migration role. JSON payloads require appropriate storage policy.
use serde::{de::DeserializeOwned, Serialize};
use std::future::Future;
use tokio_postgres::Client;

/// SQL to install the checkpoint tables under a migration role before serving requests.
pub const SCHEMA: &str = include_str!("recovery.sql");

#[derive(Debug, thiserror::Error)]
/// Checkpoint operation failure. An uncertain effect requires explicit reconciliation.
pub enum Failure {
    #[error("invalid checkpoint key, budget or cost")]
    /// The key, budget or cost failed validation.
    Invalid,
    #[error("checkpoint does not match the immutable request")]
    /// Stored data differs from the immutable request or initial run budget.
    Conflict,
    #[error("insufficient remaining budget")]
    /// Remaining units cannot cover the step.
    Exhausted,
    #[error("unconfirmed effect, reconcile before continuing")]
    /// A reservation exists without a confirmed result. Reconcile it before continuing.
    Uncertain,
    #[error("cannot encode or decode checkpoint")]
    /// The request or answer could not be encoded or decoded within the payload limits.
    Payload,
    #[error("checkpoint store unavailable")]
    /// PostgreSQL could not complete a checkpoint operation.
    Store(#[from] tokio_postgres::Error),
    #[cfg(feature = "pooled")]
    #[error("checkpoint connection unavailable")]
    /// A connection could not be leased from the pool.
    Pool(#[from] deadpool_postgres::PoolError),
}
type Result<T> = std::result::Result<T, Failure>;

macro_rules! key {
    ($name:ident) => {
        #[derive(Clone, Debug, Eq, PartialEq)]
        /// Stable identifier scoped to the application-authorized workflow namespace.
        pub struct $name(String);
        impl $name {
            /// Accept 1 to 200 ASCII letters, digits or characters from `._:/-`.
            pub fn new(value: impl Into<String>) -> Result<Self> {
                let value = value.into();
                if value.is_empty()
                    || value.len() > 200
                    || !value
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"._:/-".contains(&b))
                {
                    return Err(Failure::Invalid);
                }
                Ok(Self(value))
            }
        }
    };
}
key!(RunId);
key!(StepId);
key!(Receipt);
macro_rules! units {
    ($name:ident) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        /// Positive units used to account for a workflow's budget.
        pub struct $name(i64);
        impl $name {
            /// Reject zero so a reservation always consumes positive units.
            pub fn new(units: u32) -> Result<Self> {
                if units == 0 {
                    return Err(Failure::Invalid);
                }
                Ok(Self(units.into()))
            }
        }
    };
}
units!(Budget);
units!(Cost);

/// A durable run using a borrowed PostgreSQL client for sequential steps.
pub struct Checkpoint<'a> {
    db: &'a mut Client,
    run: RunId,
}
fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(value).map_err(|_| Failure::Payload)?;
    if bytes.len() > 1024 * 1024 {
        return Err(Failure::Payload);
    }
    Ok(bytes)
}
/// The request must bind every input to the effect, including the model and policy version.
pub struct Step {
    id: StepId,
    request: Vec<u8>,
    cost: Cost,
}
impl Step {
    /// Bind a step ID and cost to a serialized request of at most one MiB. Keep its encoding
    /// stable.
    pub fn new(id: StepId, request: &impl Serialize, cost: Cost) -> Result<Self> {
        Ok(Self {
            id,
            request: encode(request)?,
            cost,
        })
    }
}
impl<'a> Checkpoint<'a> {
    /// Open or create the run. An existing run must have the same initial budget.
    pub async fn resume(db: &'a mut Client, run: RunId, budget: Budget) -> Result<Self> {
        db.execute(
            "INSERT INTO hybrid_agent_v1.runs(id,budget,remaining)
             VALUES($1,$2,$2) ON CONFLICT DO NOTHING",
            &[&run.0, &budget.0],
        )
        .await?;
        let row = db
            .query_one(
                "SELECT budget FROM hybrid_agent_v1.runs WHERE id=$1",
                &[&run.0],
            )
            .await?;
        if row.get::<_, i64>(0) != budget.0 {
            return Err(Failure::Conflict);
        }
        Ok(Self { db, run })
    }
    /// Read unreserved units from the durable run.
    pub async fn remaining(&self) -> Result<u32> {
        let row = self
            .db
            .query_one(
                "SELECT remaining FROM hybrid_agent_v1.runs WHERE id=$1",
                &[&self.run.0],
            )
            .await?;
        row.get::<_, i64>(0)
            .try_into()
            .map_err(|_| Failure::Invalid)
    }
    /// Reserve durably before invoking the callback. There is no open transaction
    /// during the external call. On cancellation the reservation stays pending.
    pub async fn execute<T, F, Fut, E>(&mut self, step: &Step, effect: F) -> Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce() -> Fut,
        Fut: Future<Output = std::result::Result<T, E>>,
    {
        if let Some(result) = self.reserve(step).await? {
            return Ok(result);
        }
        let answer = effect().await.map_err(|_| Failure::Uncertain)?;
        self.complete(step, &answer, None).await?;
        Ok(answer)
    }
    async fn reserve<T: DeserializeOwned>(&mut self, step: &Step) -> Result<Option<T>> {
        let tx = self.db.transaction().await?;
        let id = &self.run.0;
        let row = tx
            .query_one(
                "SELECT remaining FROM hybrid_agent_v1.runs WHERE id=$1 FOR UPDATE",
                &[id],
            )
            .await?;
        let remaining: i64 = row.get(0);
        if let Some(old) = tx
            .query_opt(
                "SELECT request,cost,result FROM hybrid_agent_v1.steps
             WHERE run_id=$1 AND step_id=$2",
                &[id, &step.id.0],
            )
            .await?
        {
            if old.get::<_, Vec<u8>>(0) != step.request || old.get::<_, i64>(1) != step.cost.0 {
                return Err(Failure::Conflict);
            }
            let result = old.get::<_, Option<Vec<u8>>>(2).ok_or(Failure::Uncertain)?;
            tx.commit().await?;
            return serde_json::from_slice(&result)
                .map(Some)
                .map_err(|_| Failure::Payload);
        }
        if tx
            .query_opt(
                "SELECT 1 FROM hybrid_agent_v1.steps WHERE run_id=$1 AND result IS NULL",
                &[id],
            )
            .await?
            .is_some()
        {
            return Err(Failure::Uncertain);
        }
        if remaining < step.cost.0 {
            return Err(Failure::Exhausted);
        }
        tx.execute(
            "UPDATE hybrid_agent_v1.runs SET remaining=remaining-$2 WHERE id=$1",
            &[id, &step.cost.0],
        )
        .await?;
        tx.execute(
            "INSERT INTO hybrid_agent_v1.steps(run_id,step_id,request,cost) VALUES($1,$2,$3,$4)",
            &[id, &step.id.0, &step.request, &step.cost.0],
        )
        .await?;
        tx.commit().await?;
        Ok(None)
    }
    /// Only call after independent verification and authorization by the application.
    pub async fn reconcile(
        &mut self,
        step: &Step,
        receipt: Receipt,
        answer: &impl Serialize,
    ) -> Result<()> {
        self.complete(step, answer, Some(receipt)).await
    }
    async fn complete(
        &mut self,
        step: &Step,
        answer: &impl Serialize,
        receipt: Option<Receipt>,
    ) -> Result<()> {
        let bytes = encode(answer)?;
        let rows = self
            .db
            .execute(
                "UPDATE hybrid_agent_v1.steps SET result=$5,receipt=$6,completed_at=now()
            WHERE run_id=$1 AND step_id=$2 AND request=$3 AND cost=$4 AND result IS NULL",
                &[
                    &self.run.0,
                    &step.id.0,
                    &step.request,
                    &step.cost.0,
                    &bytes,
                    &receipt.map(|r| r.0),
                ],
            )
            .await?;
        if rows != 1 {
            return Err(Failure::Conflict);
        }
        Ok(())
    }
}

/// Borrow a connection per database phase. The pool must point at the same journal
/// for the full lifetime of the run. Configure acquisition timeouts on the pool.
#[cfg(feature = "pooled")]
#[derive(Clone)]
pub struct PooledCheckpoint {
    pool: deadpool_postgres::Pool,
    run: RunId,
}
#[cfg(feature = "pooled")]
impl PooledCheckpoint {
    /// Open the durable run with an immutable initial budget and release the setup connection.
    pub async fn resume(pool: deadpool_postgres::Pool, run: RunId, budget: Budget) -> Result<Self> {
        let mut db = pool.get().await?;
        Checkpoint::resume(&mut db, run.clone(), budget).await?;
        Ok(Self { pool, run })
    }
    fn session<'a>(&self, db: &'a mut Client) -> Checkpoint<'a> {
        Checkpoint {
            db,
            run: self.run.clone(),
        }
    }
    /// Read the available units using a short-lived pool lease.
    pub async fn remaining(&self) -> Result<u32> {
        let mut db = self.pool.get().await?;
        self.session(&mut db).remaining().await
    }
    /// Record a trusted receipt and verified answer for a previously reserved step.
    pub async fn reconcile(
        &self,
        step: &Step,
        receipt: Receipt,
        answer: &impl Serialize,
    ) -> Result<()> {
        let mut db = self.pool.get().await?;
        self.session(&mut db).reconcile(step, receipt, answer).await
    }
    /// Reserve before calling the effect. Return a saved result on replay. Unconfirmed effects
    /// require reconciliation.
    pub async fn execute<T, F, Fut, E>(&self, step: &Step, effect: F) -> Result<T>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce() -> Fut,
        Fut: Future<Output = std::result::Result<T, E>>,
    {
        {
            let mut db = self.pool.get().await?;
            if let Some(value) = self.session(&mut db).reserve(step).await? {
                return Ok(value);
            }
        }
        let answer = effect().await.map_err(|_| Failure::Uncertain)?;
        let mut db = self.pool.get().await?;
        self.session(&mut db).complete(step, &answer, None).await?;
        Ok(answer)
    }
}

/// Bind a single externally delivered job to an immutable step. The adapter owns
/// broker-specific acknowledgement (including partition ordering if applicable).
#[cfg(feature = "pooled")]
#[derive(Debug, thiserror::Error)]
pub enum DeliveryFailure {
    #[error(transparent)]
    /// The durable step failed or needs reconciliation.
    Step(#[from] Failure),
    #[error("durable result saved, delivery acknowledgement unconfirmed")]
    /// The result is durable but the broker did not confirm the acknowledgement.
    Acknowledge(#[source] crate::Error),
}
#[cfg(feature = "pooled")]
impl PooledCheckpoint {
    /// A redelivery with the same run and step retries only the acknowledgement.
    /// Pending effects require reconciliation and never trigger acknowledgement.
    pub async fn deliver<T, F, Fut, E, A, Ack>(
        &self,
        step: &Step,
        effect: F,
        acknowledge: A,
    ) -> std::result::Result<T, DeliveryFailure>
    where
        T: Serialize + DeserializeOwned,
        F: FnOnce() -> Fut,
        Fut: Future<Output = std::result::Result<T, E>>,
        A: FnOnce() -> Ack,
        Ack: Future<Output = crate::Result>,
    {
        let answer = self.execute(step, effect).await?;
        acknowledge().await.map_err(DeliveryFailure::Acknowledge)?;
        Ok(answer)
    }
}
