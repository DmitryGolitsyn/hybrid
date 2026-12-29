//! Two bounded pools. Acquiring one connection from each avoids a hold-and-wait
//! cycle between requests sharing one pool of journal and recipient connections.
use super::{
    memory::{self, Memory},
    Activity, Connection, Scope, Worker,
};
use crate::{memory::Preference, Authority, Error, Result};
use deadpool_postgres::{Manager, Pool};
use std::num::NonZeroUsize;
use tokio_postgres::{
    tls::{MakeTlsConnect, TlsConnect},
    Config, Socket,
};

/// Provision once per service. At most two database connections per worker.
#[derive(Clone)]
pub struct MemoryPool {
    journal: Pool,
    recipient: Pool,
}
impl MemoryPool {
    /// Supply your own TLS connector and a database containing both schemas.
    pub fn new<T>(config: Config, tls: T, workers: NonZeroUsize) -> Result<Self>
    where
        T: MakeTlsConnect<Socket> + Clone + Sync + Send + 'static,
        T::Stream: Sync + Send,
        T::TlsConnect: Sync + Send,
        <T::TlsConnect as TlsConnect<Socket>>::Future: Send,
    {
        if workers.get() > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(Error::Invalid);
        }
        let build = || {
            Pool::builder(Manager::new(config.clone(), tls.clone()))
                .max_size(workers.get())
                .build()
                .map_err(|_| Error::Invalid)
        };
        Ok(Self {
            journal: build()?,
            recipient: build()?,
        })
    }
    /// Run once as a migration role, before starting application traffic.
    pub async fn install(&self, scope: &Scope) -> Result<()> {
        scope
            .attempt(Activity::Task, async {
                let mut connection =
                    measured!(Checkout, self.journal.get().await).map_err(Error::Pool)?;
                memory::install(&mut connection).await
            })
            .await
    }
    /// Confirm schema availability without touching business state.
    pub async fn check(&self, scope: &Scope) -> Result<()> {
        scope
            .attempt(Activity::Inspect, async {
                let client = measured!(Checkout, self.journal.get().await).map_err(Error::Pool)?;
                client
                    .batch_execute(
                        "SELECT 1 FROM hybrid_v1.operations, hybrid_v1.predecessor,
                memory_v1.receipt, memory_v1.preference, memory_v1.review_log LIMIT 0",
                    )
                    .await?;
                Ok(())
            })
            .await
    }
    /// Checkout, prepare and return both leases together. Drop the worker before
    /// waiting for user consent. Always use the same scope for the request.
    pub async fn worker(
        &self,
        scope: &Scope,
        auth: Authority,
    ) -> Result<Worker<Preference, Memory>> {
        scope
            .attempt(Activity::Task, async {
                let journal = Connection::Lease(
                    measured!(Checkout, self.journal.get().await).map_err(Error::Pool)?,
                );
                let recipient = Connection::Lease(
                    measured!(Checkout, self.recipient.get().await).map_err(Error::Pool)?,
                );
                let memory = Memory::open(recipient, auth.clone()).await?;
                Worker::open(journal, auth, memory).await
            })
            .await
    }
    /// Stop new leases. Existing workers release clients when dropped.
    pub fn close(&self) {
        self.journal.close();
        self.recipient.close();
    }
}

use super::memory::Review;
use crate::{Command, OperationId, Phase, SequenceStep};

/// Lightweight, owner-bound facade. Each method returns both database leases
/// before the caller can wait for a user, operator or another service.
#[derive(Clone)]
pub struct Preferences {
    pool: MemoryPool,
    auth: Authority,
}

impl MemoryPool {
    /// Bind identity, not a cached grant. Authority continues to check current access.
    pub fn bind(&self, auth: Authority) -> Preferences {
        Preferences {
            pool: self.clone(),
            auth,
        }
    }
}

struct JournalOnly;

impl Preferences {
    async fn journal(&self, scope: &Scope) -> Result<Worker<Preference, JournalOnly>> {
        scope
            .attempt(Activity::Task, async {
                let lease =
                    measured!(Checkout, self.pool.journal.get().await).map_err(Error::Pool)?;
                Worker::open(Connection::Lease(lease), self.auth.clone(), JournalOnly).await
            })
            .await
    }
    async fn worker(&self, scope: &Scope) -> Result<Worker<Preference, Memory>> {
        self.pool.worker(scope, self.auth.clone()).await
    }
    /// Persist a proposal without sending it. Reusing the ID with a different command returns [`Error::Mismatch`].
    pub async fn propose(&self, scope: &Scope, cmd: &Command<Preference>) -> Result<Phase> {
        self.journal(scope).await?.within(scope).propose(cmd).await
    }
    /// Store the predecessor with the proposal so the ordering survives a process restart.
    pub async fn propose_after(
        &self,
        scope: &Scope,
        cmd: &Command<Preference>,
        prior: &OperationId,
    ) -> Result<Phase> {
        self.journal(scope)
            .await?
            .within(scope)
            .propose_after(cmd, prior)
            .await
    }
    /// Record consent for the exact command displayed to the user. The host obtains consent.
    /// A mismatch leaves the stored proposal unchanged. Repeating approval after cancellation
    /// returns [`Phase::Cancelled`]. Use [`Self::resume`] separately to attempt delivery.
    pub async fn approve(&self, scope: &Scope, cmd: &Command<Preference>) -> Result<Phase> {
        let mut worker = self.journal(scope).await?;
        // The concrete Preference schema has a canonical, lossless encoding.
        // Derive only a CAS candidate, never a permission or a dispatch right.
        // advance.sql checks the entire old document plus owner, phase and revision.
        // A miss follows the original read path (duplicate, cancellation, mismatch).
        worker.last = Some(crate::State::proposal(cmd));
        worker.within(scope).approve(cmd).await
    }
    /// Read the current journal phase without attempting delivery.
    pub async fn phase(&self, scope: &Scope, id: &OperationId) -> Result<Phase> {
        self.journal(scope).await?.within(scope).phase(id).await
    }
    /// Request durable cancellation. An effect already committed by the recipient remains in force.
    pub async fn cancel(&self, scope: &Scope, id: &OperationId) -> Result<Phase> {
        self.journal(scope).await?.within(scope).cancel(id).await
    }
    /// Advance the recorded operation. Uncertain delivery is reconciled by receipt lookup.
    /// After a timeout, keep the same ID and inspect the phase before deciding what to do.
    pub async fn resume(&self, scope: &Scope, id: &OperationId) -> Result<Phase> {
        self.worker(scope).await?.within(scope).resume(id).await
    }
    /// Check the predecessor for this call. Use [`Self::propose_after`] for durable ordering.
    pub async fn resume_after(
        &self,
        scope: &Scope,
        id: &OperationId,
        prior: &OperationId,
    ) -> Result<SequenceStep> {
        self.worker(scope)
            .await?
            .within(scope)
            .resume_after(id, prior)
            .await
    }
    /// Reserve a polling slot for this owner. Only [`Self::resume`] can advance the selected operation.
    pub async fn next_due(&self, scope: &Scope) -> Result<Option<OperationId>> {
        self.journal(scope).await?.within(scope).next_due().await
    }
    /// Read the command for operator review. Returns `None` outside [`Phase::Review`].
    pub async fn pending_review(
        &self,
        scope: &Scope,
        id: &OperationId,
    ) -> Result<Option<Command<Preference>>> {
        self.journal(scope)
            .await?
            .within(scope)
            .pending_review(id)
            .await
    }
    /// Reject changes to the displayed command. The authorization predicate must
    /// be local and side-effect free. Fetch remote policy before taking leases.
    pub async fn refuse_unconfirmed(
        &self,
        scope: &Scope,
        displayed: &Command<Preference>,
        review: &Review,
        authorized: impl Fn(&Review, &Command<Preference>) -> bool,
    ) -> Result<Phase> {
        self.worker(scope)
            .await?
            .within(scope)
            .refuse_unconfirmed(&displayed.id, review, |decision, stored| {
                stored == displayed && authorized(decision, stored)
            })
            .await
    }
}

#[cfg(feature = "billing")]
mod credits;
#[cfg(feature = "billing")]
pub use credits::{ModelLedger, ModelSpend};
