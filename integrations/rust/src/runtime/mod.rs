//! Native Tokio worker. Admission and cancellation are shared across the workflow.
use crate::{
    decode_state, wire, Authority, Command, Error, Event, OperationId, Payload, Phase, Receipt,
    Reply, Result, SequenceStep, State, Statements,
};
use hybrid::delivery::Next;
pub use hybrid_runtime::{Activity, Runtime, RuntimeError, Scope};
use std::future::Future;
use tokio_postgres::{Client, Transaction};

#[cfg(feature = "pg-timing")]
pub mod timing;

// With the feature off this expands to the original expression.
macro_rules! measured {
    ($step:ident, $operation:expr) => {{
        #[cfg(feature = "pg-timing")]
        let _timer = $crate::runtime::timing::Timer::start($crate::runtime::timing::Step::$step);
        $operation
    }};
}

pub mod memory;
#[cfg(feature = "pool")]
mod pool;
#[cfg(feature = "pool")]
pub use pool::{MemoryPool, Preferences};
#[cfg(feature = "billing")]
pub use pool::{ModelLedger, ModelSpend};

enum Connection {
    Owned(Client),
    #[cfg(feature = "pool")]
    Lease(deadpool_postgres::Object),
}
impl std::ops::Deref for Connection {
    type Target = Client;
    fn deref(&self) -> &Client {
        match self {
            Self::Owned(client) => client,
            #[cfg(feature = "pool")]
            Self::Lease(client) => client,
        }
    }
}
impl std::ops::DerefMut for Connection {
    fn deref_mut(&mut self) -> &mut Client {
        match self {
            Self::Owned(client) => client,
            #[cfg(feature = "pool")]
            Self::Lease(client) => client,
        }
    }
}
impl Connection {
    async fn prepare(&self, sql: &str) -> Result<tokio_postgres::Statement> {
        Ok(match self {
            Self::Owned(client) => client.prepare(sql).await?,
            #[cfg(feature = "pool")]
            Self::Lease(client) => client.prepare_cached(sql).await?,
        })
    }
}

impl From<RuntimeError> for Error {
    fn from(stop: RuntimeError) -> Self {
        Self::Runtime(stop)
    }
}

/// A lost reply never permits a new send. Lookup must be read-only.
pub trait Recipient<T> {
    /// Attempt delivery once. Atomically bind a durable receipt to the effect, keyed by
    /// operation.
    fn send(
        &mut self,
        cmd: &Command<T>,
        scope: &Scope,
    ) -> impl Future<Output = Result<Reply<Receipt<T>>>> + Send;
    /// Read a previous receipt for this exact command without issuing a new write.
    fn lookup(
        &mut self,
        cmd: &Command<T>,
    ) -> impl Future<Output = Result<Option<Receipt<T>>>> + Send;
}

/// Keep the RAII rollback guard and recheck authority before COMMIT.
/// Always poll the SET LOCAL before the first DML on the same connection.
async fn begin<'a>(db: &'a mut Client, scope: &Scope) -> Result<(Transaction<'a>, String)> {
    let tx = measured!(Begin, db.transaction().await)?;
    let millis = scope.remaining()?.as_millis().clamp(1, i32::MAX as u128);
    // Only the computed integer can enter this statement. Business data stays bound.
    let limit = format!("SET LOCAL statement_timeout = {millis}");
    Ok((tx, limit))
}

async fn start_write<'a>(
    db: &'a mut Client,
    scope: &Scope,
    statement: &tokio_postgres::Statement,
    args: &[&(dyn tokio_postgres::types::ToSql + Sync)],
) -> Result<(Transaction<'a>, u64)> {
    let (tx, limit) = begin(db, scope).await?;
    let (_, count) = measured!(
        Write,
        tokio::try_join!(biased; tx.batch_execute(&limit), tx.execute(statement,args))
    )?;
    Ok((tx, count))
}

impl<T: Clone> State<T> {
    fn proposal(cmd: &Command<T>) -> Self {
        Self {
            command: cmd.clone(),
            revision: 0,
            phase: Phase::Proposed,
            cancellation: 0,
            receipt: None,
        }
    }
}

/// Bind one worker to one authenticated owner. Use separate workers for parallel work.
pub struct Worker<T, R> {
    db: Connection,
    auth: Authority,
    recipient: R,
    sql: Statements,
    // One speculative prior state, never authority to send. Only used as a
    // compare-and-swap input. A miss always reads the durable row.
    last: Option<State<T>>,
}
/// A borrowed worker sharing one absolute deadline across all steps.
pub struct Scoped<'a, T, R> {
    worker: &'a mut Worker<T, R>,
    scope: &'a Scope,
}

impl<T: Payload, R: Recipient<T>> Worker<T, R> {
    /// Prepare one client for one owner before processing work.
    pub async fn new(db: Client, auth: Authority, recipient: R) -> Result<Self> {
        Self::open(Connection::Owned(db), auth, recipient).await
    }
}

// Journal operations do not require a recipient lease. Delivery methods below
// remain available only when R implements Recipient<T>.
impl<T: Payload, R> Worker<T, R> {
    async fn open(db: Connection, auth: Authority, recipient: R) -> Result<Self> {
        const LOAD: &str = "SELECT subject,revision,phase,document FROM hybrid_v1.operations
            WHERE tenant=$1 AND operation=$2";
        let (insert, advance, load) = measured!(
            Prepare,
            tokio::try_join!(
                db.prepare(include_str!("../../sql/propose.sql")),
                db.prepare(include_str!("../../sql/advance.sql")),
                db.prepare(LOAD),
            )
        )?;
        let sql = Statements {
            insert,
            advance,
            load,
        };
        Ok(Self {
            db,
            auth,
            recipient,
            sql,
            last: None,
        })
    }
    /// Each operation uses the same absolute deadline. No slot is held between calls.
    pub fn within<'a>(&'a mut self, scope: &'a Scope) -> Scoped<'a, T, R> {
        Scoped {
            worker: self,
            scope,
        }
    }
    async fn load(&self, id: &OperationId) -> Result<State<T>> {
        let owner = &self.auth.owner;
        self.auth.check(owner)?;
        let row = measured!(
            Read,
            self.db
                .query_opt(&self.sql.load, &[&owner.tenant.0, &id.0])
                .await
        )?
        .ok_or(Error::Missing)?;
        self.auth.check(owner)?;
        decode_state(&row, owner, id)
    }
    async fn propose(
        &mut self,
        scope: &Scope,
        cmd: &Command<T>,
        previous: Option<&OperationId>,
    ) -> Result<Phase> {
        self.auth.check(&cmd.owner)?;
        if let Some(id) = previous {
            if id == &cmd.id {
                return Err(Error::Invalid);
            }
            let predecessor = self.load(id).await?;
            if predecessor.command.expected.next()? != cmd.expected {
                return Err(Error::Mismatch);
            }
        }
        if self.auth.permits(cmd) {
            let state = State::proposal(cmd);
            let raw = wire::encode(&state)?;
            if wire::decode::<State<T>>(&raw)?.command != *cmd {
                return Err(Error::Invalid);
            }
            let (tx, n) = start_write(
                &mut self.db,
                scope,
                &self.sql.insert,
                &[&cmd.owner.tenant.0, &cmd.id.0, &cmd.owner.subject.0, &raw],
            )
            .await?;
            if n == 1 {
                if let Some(id) = previous {
                    tx.execute("INSERT INTO hybrid_v1.predecessor(tenant,operation,previous) VALUES($1,$2,$3)",
                        &[&cmd.owner.tenant.0,&cmd.id.0,&id.0]).await?;
                }
                scope.remaining()?;
                if !self.auth.permits(cmd) {
                    return Err(Error::Access);
                }
                measured!(Commit, tx.commit().await)?;
                self.last = Some(state);
                return Ok(Phase::Proposed);
            }
        }
        let stored = self.load(&cmd.id).await.map_err(|e| {
            if matches!(e, Error::Missing) {
                Error::Access
            } else {
                e
            }
        })?;
        if stored.command != *cmd {
            return Err(Error::Mismatch);
        }
        if let Some(id) = previous {
            let prior = self
                .db
                .query_opt(
                    "SELECT previous FROM hybrid_v1.predecessor WHERE tenant=$1 AND operation=$2",
                    &[&cmd.owner.tenant.0, &cmd.id.0],
                )
                .await?;
            if prior
                .and_then(|row| row.try_get::<_, String>(0).ok())
                .as_deref()
                != Some(id.as_str())
            {
                return Err(Error::Mismatch);
            }
        }
        Ok(stored.phase)
    }
    async fn advance(
        &mut self,
        scope: &Scope,
        state: &State<T>,
        event: Event,
        receipt: Option<Receipt<T>>,
    ) -> Result<State<T>> {
        let cmd = &state.command;
        let (next, event) = state.changed(&self.auth, event, receipt)?;
        let (tx, n) = start_write(
            &mut self.db,
            scope,
            &self.sql.advance,
            &[
                &cmd.owner.tenant.0,
                &cmd.id.0,
                &state.revision,
                &wire::phase::code(next.phase),
                &wire::encode(&next)?,
                &wire::event(event),
                &wire::encode(state)?,
                &cmd.owner.subject.0,
                &wire::phase::code(state.phase),
            ],
        )
        .await?;
        if n != 1 {
            return Err(Error::Stale);
        }
        scope.remaining()?;
        self.auth.check(&cmd.owner)?;
        if (matches!(event, Event::Approve | Event::Claim) && !self.auth.permits(cmd))
            || (event == Event::Cancel && (self.auth.access)() != crate::Access::Write)
        {
            return Err(Error::Access);
        }
        measured!(Commit, tx.commit().await)?;
        Ok(next)
    }
    async fn approve(&mut self, scope: &Scope, cmd: &Command<T>) -> Result<Phase> {
        self.auth.check(&cmd.owner)?;
        if let Some(prior) = self
            .last
            .take()
            .filter(|s| s.phase == Phase::Proposed && s.command == *cmd)
        {
            match self.advance(scope, &prior, Event::Approve, None).await {
                Ok(next) => {
                    let phase = next.phase;
                    self.last = Some(next);
                    return Ok(phase);
                }
                Err(Error::Stale) => (), // another worker changed it before consent
                Err(error) => return Err(error),
            }
        }
        let state = self.load(&cmd.id).await?;
        if state.command != *cmd {
            return Err(Error::Mismatch);
        }
        if state.phase != Phase::Proposed {
            return Ok(state.phase);
        }
        let next = self.advance(scope, &state, Event::Approve, None).await?;
        let phase = next.phase;
        self.last = Some(next);
        Ok(phase)
    }
}

impl<T: Payload, R: Recipient<T>> Worker<T, R> {
    async fn resume_id(&mut self, scope: &Scope, id: &OperationId) -> Result<Phase> {
        if let Some(prior) = self
            .last
            .take()
            .filter(|s| s.phase == Phase::Ready && s.command.id == *id)
        {
            // Only a failed CAS can fall back. Never retry send or receipt handling.
            match self.advance(scope, &prior, Event::Claim, None).await {
                Ok(owned) => return self.deliver_claim(scope, owned).await,
                Err(Error::Stale) => (),
                Err(error) => return Err(error),
            }
        }
        let state = self.load(id).await?;
        self.resume(scope, state).await
    }
    async fn deliver_claim(&mut self, scope: &Scope, state: State<T>) -> Result<Phase> {
        if state.phase != Phase::Sending {
            return Ok(state.phase);
        }
        scope.remaining()?;
        if !self.auth.permits(&state.command) {
            return Err(Error::Access);
        }
        match self.recipient.send(&state.command, scope).await? {
            Reply::Confirmed(r) => self.resolve(scope, state, Some(r)).await,
            Reply::Lost => Ok(self.advance(scope, &state, Event::Lost, None).await?.phase),
        }
    }
    async fn resume(&mut self, scope: &Scope, mut state: State<T>) -> Result<Phase> {
        match state.phase.next_step() {
            Next::Idle => Ok(state.phase),
            Next::Claim => {
                let owned = self.advance(scope, &state, Event::Claim, None).await?;
                self.deliver_claim(scope, owned).await
            }
            Next::Recover | Next::Lookup => {
                if state.phase == Phase::Sending {
                    state = self.advance(scope, &state, Event::Lost, None).await?;
                }
                let receipt = self.recipient.lookup(&state.command).await?;
                self.resolve(scope, state, receipt).await
            }
        }
    }
    async fn resolve(
        &mut self,
        scope: &Scope,
        state: State<T>,
        received: Option<Receipt<T>>,
    ) -> Result<Phase> {
        let event = match &received {
            Some(r) => r.verify(&state.command)?,
            None if state.phase == Phase::Review => return Ok(Phase::Review),
            None => Event::Missing,
        };
        Ok(self.advance(scope, &state, event, received).await?.phase)
    }
}

impl<T: Payload, R> Scoped<'_, T, R> {
    /// Store the immutable proposal. No effect is dispatched.
    pub async fn propose(&mut self, cmd: &Command<T>) -> Result<Phase> {
        self.scope
            .attempt(
                Activity::Propose,
                self.worker.propose(self.scope, cmd, None),
            )
            .await
    }
    /// Store a dependency with a new proposal. All writers, including Go, are guarded by SQL.
    pub async fn propose_after(
        &mut self,
        cmd: &Command<T>,
        previous: &OperationId,
    ) -> Result<Phase> {
        self.scope
            .attempt(
                Activity::Propose,
                self.worker.propose(self.scope, cmd, Some(previous)),
            )
            .await
    }
    /// Record consent only after the application has confirmed the exact command.
    pub async fn approve(&mut self, cmd: &Command<T>) -> Result<Phase> {
        self.scope
            .attempt(Activity::Approve, self.worker.approve(self.scope, cmd))
            .await
    }
    /// Inspect a single operation without attempting delivery.
    pub async fn phase(&self, id: &OperationId) -> Result<Phase> {
        self.scope
            .attempt(Activity::Inspect, async {
                Ok(self.worker.load(id).await?.phase)
            })
            .await
    }
    /// Request durable cancellation. This cannot reverse a committed recipient effect.
    pub async fn cancel(&mut self, id: &OperationId) -> Result<Phase> {
        self.scope
            .attempt(Activity::Cancel, async {
                let state = self.worker.load(id).await?;
                if state.cancellation == 1 || state.phase.transition(Event::Cancel).is_none() {
                    return Ok(state.phase);
                }
                Ok(self
                    .worker
                    .advance(self.scope, &state, Event::Cancel, None)
                    .await?
                    .phase)
            })
            .await
    }
}

impl<T: Payload, R: Recipient<T>> Scoped<'_, T, R> {
    /// Advance from durable state. Uncertain sends are reconciled by lookup only.
    pub async fn resume(&mut self, id: &OperationId) -> Result<Phase> {
        self.scope
            .attempt(Activity::Resume, self.worker.resume_id(self.scope, id))
            .await
    }
    /// Check a predecessor for this call only. Use propose_after for durable ordering.
    pub async fn resume_after(
        &mut self,
        id: &OperationId,
        predecessor: &OperationId,
    ) -> Result<SequenceStep> {
        self.scope
            .attempt(Activity::Resume, async {
                if id == predecessor {
                    return Err(Error::Invalid);
                }
                let prior = self.worker.load(predecessor).await?;
                if prior.phase != Phase::Applied {
                    return Ok(SequenceStep::Blocked {
                        predecessor: prior.phase,
                    });
                }
                let current = self.worker.load(id).await?;
                if current.command.expected != prior.receipt.ok_or(Error::Invalid)?.version {
                    return Err(Error::Mismatch);
                }
                Ok(SequenceStep::Resumed(
                    self.worker.resume(self.scope, current).await?,
                ))
            })
            .await
    }
}

impl<T: Payload, R> Scoped<'_, T, R> {
    /// Reserve a polling slot, never a dispatch right. Inspect the result of resume.
    pub async fn next_due(&mut self) -> Result<Option<OperationId>> {
        self.scope
            .attempt(Activity::Poll, async {
                let owner = &self.worker.auth.owner;
                self.worker.auth.check(owner)?;
                self.worker
                    .db
                    .query_opt(
                        include_str!("../../sql/next.sql"),
                        &[&owner.tenant.0, &owner.subject.0],
                    )
                    .await?
                    .map(|r| OperationId::new(r.try_get::<_, String>(0)?))
                    .transpose()
            })
            .await
    }
}
