//! Typed PostgreSQL adapter for hybrid::delivery. One client per port, optionally asynchronous.
//! The application supplies authenticated scopes, database clients and retry policy.
#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]
#![deny(missing_docs)]
#[cfg(any(feature = "runtime", feature = "blocking"))]
use hybrid::delivery::Event;
#[cfg(feature = "blocking")]
use hybrid::delivery::{self, Claim, Journal, Recipient};
pub use hybrid::delivery::{Phase, Reply};
#[cfg(feature = "blocking")]
use postgres::Client;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::{fmt, sync::Arc, time::SystemTime};
#[cfg(any(feature = "runtime", feature = "blocking"))]
use tokio_postgres::Statement;

#[cfg(feature = "blocking")]
pub mod archive;
#[cfg(feature = "blocking")]
pub mod legacy;
pub mod memory;

mod wire;

#[derive(Debug)]
/// Failure at the journal, recipient or authorization boundary.
pub enum Error {
    /// PostgreSQL reported an error. Verify durable state if commit acknowledgement was lost.
    Database(tokio_postgres::Error),
    #[cfg(feature = "runtime")]
    /// The shared runtime stopped the operation or declined admission.
    Runtime(hybrid_runtime::RuntimeError),
    #[cfg(feature = "pool")]
    /// A managed database connection was unavailable.
    Pool(deadpool_postgres::PoolError),
    /// Reading the legacy snapshot failed.
    Snapshot(std::io::Error),
    /// The command or stored state failed validation.
    Invalid,
    /// The requested operation is unavailable to this authority.
    Access,
    /// No matching operation could be loaded.
    Missing,
    /// The supplied command differs from the one already bound to this ID.
    Mismatch,
    /// A concurrent writer changed the expected revision. Reload before continuing.
    Stale,
    /// The predecessor has no matching applied receipt. No new claim was granted.
    Blocked,
}
impl From<tokio_postgres::Error> for Error {
    fn from(error: tokio_postgres::Error) -> Self {
        if error.code().is_some_and(|code| code.code() == "HF001") {
            Self::Blocked
        } else {
            Self::Database(error)
        }
    }
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            #[cfg(feature = "runtime")]
            Self::Runtime(stop) => return stop.fmt(f),
            Self::Database(_) => "database operation failed",
            #[cfg(feature = "pool")]
            Self::Pool(_) => "database pool unavailable",
            Self::Snapshot(_) => "snapshot read failed",
            Self::Invalid => "invalid command or stored state",
            Self::Access => "operation unavailable",
            Self::Missing => "operation not found",
            Self::Mismatch => "operation refers to a different command",
            Self::Blocked => "predecessor has no matching applied receipt",
            Self::Stale => "concurrent transition, reload the operation",
        })
    }
}
impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        #[cfg(feature = "runtime")]
        if let Self::Runtime(err) = self {
            return Some(err);
        }
        #[cfg(feature = "pool")]
        if let Self::Pool(err) = self {
            return Some(err);
        }
        if let Self::Database(err) = self {
            Some(err)
        } else if let Self::Snapshot(err) = self {
            Some(err)
        } else {
            None
        }
    }
}
/// Result of a PostgreSQL adapter operation.
pub type Result<T> = std::result::Result<T, Error>;

macro_rules! id {
    ($name:ident) => {
        #[derive(Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
        #[serde(try_from = "String")]
        /// A validated identifier. Keep the same identity across retries and reconciliation.
        pub struct $name(String);
        impl TryFrom<String> for $name {
            type Error = Error;
            fn try_from(value: String) -> Result<Self> {
                if value.is_empty() || value.trim() != value || value.contains('\0') {
                    return Err(Error::Invalid);
                }
                Ok(Self(value))
            }
        }
        impl $name {
            /// Reject empty identifiers, surrounding whitespace and embedded NUL characters.
            pub fn new(value: impl Into<String>) -> Result<Self> {
                value.into().try_into()
            }
            /// Borrow the identifier without allocating a new string.
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
    };
}
#[cfg(feature = "runtime")]
pub mod runtime;
id!(TenantId);
id!(SubjectId);
id!(OperationId);

#[derive(Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
/// Tenant and subject whose state the operation addresses.
pub struct Owner {
    /// Namespace separating identities across tenants.
    pub tenant: TenantId,
    /// Owner of the resource inside the tenant.
    pub subject: SubjectId,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
/// Current permission returned by the application's access check.
pub enum Access {
    /// No access to the owner's operations.
    None,
    /// Allow inspection without granting permission to apply changes.
    Read,
    /// Permit writes subject to ownership, expiry and workflow checks.
    Write,
}
#[derive(Clone)]
/// Bind the authenticated owner to a live access check, independent of the command.
#[cfg_attr(
    not(any(feature = "runtime", feature = "blocking")),
    expect(
        dead_code,
        reason = "Тип доступен без драйверов, полномочия проверяют сами драйверы"
    )
)]
pub struct Authority {
    owner: Owner,
    access: Arc<dyn Fn() -> Access + Send + Sync>,
}
impl Authority {
    /// Bind an authenticated owner to a fast local permission check that may run more than once.
    pub fn new(owner: Owner, access: impl Fn() -> Access + Send + Sync + 'static) -> Self {
        Self {
            owner,
            access: Arc::new(access),
        }
    }
    #[cfg(any(feature = "runtime", feature = "blocking"))]
    fn check(&self, owner: &Owner) -> Result<()> {
        if owner != &self.owner || (self.access)() == Access::None {
            Err(Error::Access)
        } else {
            Ok(())
        }
    }
    #[cfg(any(feature = "runtime", feature = "blocking"))]
    fn permits<T>(&self, cmd: &Command<T>) -> bool {
        self.owner == cmd.owner
            && (self.access)() == Access::Write
            && SystemTime::now() < cmd.expires_at
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "i64")]
/// Non-negative business version stored in PostgreSQL bigint.
pub struct Version(i64);
impl TryFrom<i64> for Version {
    type Error = Error;
    fn try_from(value: i64) -> Result<Self> {
        if value < 0 {
            Err(Error::Invalid)
        } else {
            Ok(Self(value))
        }
    }
}
impl Version {
    /// Version of a resource before its first successful update.
    pub const INITIAL: Self = Self(0);
    /// Return the nonnegative PostgreSQL bigint representation.
    pub fn value(self) -> i64 {
        self.0
    }
    /// Advance one version or fail if the signed database counter would overflow.
    pub fn next(self) -> Result<Self> {
        self.0.checked_add(1).map(Self).ok_or(Error::Invalid)
    }
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
/// Immutable intent once proposed. Approval compares the complete value.
pub struct Command<T> {
    #[serde(rename = "ID")]
    /// Stable operation key within the tenant. Reuse it for the same immutable proposal.
    pub id: OperationId,
    /// Tenant and subject authorized to receive the change.
    pub owner: Owner,
    /// Typed change shown to the person or policy approving this command.
    pub change: T,
    /// Resource version on which this proposal was based.
    pub expected: Version,
    #[serde(with = "wire::timestamp")]
    /// Absolute expiry checked before approval and delivery.
    pub expires_at: SystemTime,
}
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
/// Verified recipient evidence. Only constructors for valid outcomes are exposed.
pub struct Receipt<T> {
    command: Command<T>,
    #[serde(with = "wire::phase")]
    outcome: Phase,
    version: Version,
}
impl<T: Eq> Receipt<T> {
    /// Record a successful change at the next version. The recipient must persist it atomically.
    pub fn applied(command: Command<T>) -> Result<Self> {
        let version = command.expected.next()?;
        Ok(Self {
            command,
            outcome: Phase::Applied,
            version,
        })
    }
    /// Report a failed version check. The current version must differ from the expected one.
    pub fn conflict(command: Command<T>, current: Version) -> Result<Self> {
        if current == command.expected {
            return Err(Error::Invalid);
        }
        Ok(Self {
            command,
            outcome: Phase::Conflict,
            version: current,
        })
    }
    /// Record an explicit refusal without applying the requested change.
    pub fn denied(command: Command<T>) -> Self {
        Self {
            command,
            outcome: Phase::Denied,
            version: Version::INITIAL,
        }
    }
    /// Return the phase recorded by the recipient.
    pub fn outcome(&self) -> Phase {
        self.outcome
    }
    /// Read the resulting or conflicting version. Denials carry the initial version.
    pub fn version(&self) -> Version {
        self.version
    }
    #[cfg(any(feature = "runtime", feature = "blocking"))]
    fn verify(&self, cmd: &Command<T>) -> Result<Event> {
        if &self.command != cmd {
            return Err(Error::Mismatch);
        }
        match self.outcome {
            Phase::Applied if self.version == cmd.expected.next()? => Ok(Event::Applied),
            Phase::Conflict if self.version != cmd.expected => Ok(Event::Conflict),
            Phase::Denied if self.version == Version::INITIAL => Ok(Event::Denied),
            _ => Err(Error::Invalid),
        }
    }
}
#[cfg(any(feature = "runtime", feature = "blocking"))]
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct State<T> {
    command: Command<T>,
    revision: i64,
    #[serde(with = "wire::phase")]
    phase: Phase,
    cancellation: u8,
    receipt: Option<Receipt<T>>,
}
/// A stable, losslessly serializable value. Use the same change schema for each journal.
pub trait Payload: Clone + Eq + Serialize + DeserializeOwned {}
impl<T: Clone + Eq + Serialize + DeserializeOwned> Payload for T {}

/// Requires a migration role, before accepting work.
#[cfg(feature = "blocking")]
pub fn install(db: &mut Client) -> Result<()> {
    db.batch_execute(include_str!("../sql/journal.sql"))?;
    Ok(())
}
/// A worker bound to one authenticated owner. No database lock is held during a send.
#[cfg(feature = "blocking")]
pub struct Execution<T, R> {
    db: Client,
    auth: Authority,
    recipient: R,
    statements: Statements,
    marker: std::marker::PhantomData<T>,
}
#[cfg(any(feature = "runtime", feature = "blocking"))]
struct Statements {
    insert: Statement,
    load: Statement,
    advance: Statement,
}
#[cfg(feature = "blocking")]
impl<T: Payload, R: Recipient<Command<T>, Receipt<T>, Error>> Execution<T, R> {
    /// Prepare the blocking journal and bind it to a recipient and authority.
    pub fn new(mut db: Client, auth: Authority, recipient: R) -> Result<Self> {
        let select = "SELECT subject,revision,phase,document FROM hybrid_v1.operations
            WHERE tenant=$1 AND operation=$2";
        let statements = Statements {
            insert: db.prepare(include_str!("../sql/propose.sql"))?,
            load: db.prepare(select)?,
            advance: db.prepare(include_str!("../sql/advance.sql"))?,
        };
        Ok(Self {
            db,
            auth,
            recipient,
            statements,
            marker: std::marker::PhantomData,
        })
    }
    /// Store the exact proposal, or return its existing phase on identical replay.
    pub fn propose(&mut self, cmd: &Command<T>) -> Result<Phase> {
        self.auth.check(&cmd.owner)?;
        if !self.auth.permits(cmd) {
            return self.existing(cmd).map_err(|e| {
                if matches!(e, Error::Missing) {
                    Error::Access
                } else {
                    e
                }
            });
        }
        let state = State {
            command: cmd.clone(),
            revision: 0,
            phase: Phase::Proposed,
            cancellation: 0,
            receipt: None,
        };
        let raw = wire::encode(&state)?;
        if wire::decode::<State<T>>(&raw)?.command != *cmd {
            return Err(Error::Invalid);
        }
        let count = self.db.execute(
            &self.statements.insert,
            &[&cmd.owner.tenant.0, &cmd.id.0, &cmd.owner.subject.0, &raw],
        )?;
        if count == 1 {
            Ok(Phase::Proposed)
        } else {
            self.existing(cmd)
        }
    }
    fn existing(&mut self, cmd: &Command<T>) -> Result<Phase> {
        let state = self.load(&cmd.id)?;
        if state.command != *cmd {
            return Err(Error::Mismatch);
        }
        Ok(state.phase)
    }
    /// Record explicit consent. This never dispatches the change.
    pub fn approve(&mut self, cmd: &Command<T>) -> Result<Phase> {
        let state = self.load(&cmd.id)?;
        if state.command != *cmd {
            return Err(Error::Mismatch);
        }
        if state.phase != Phase::Proposed {
            return Ok(state.phase);
        }
        self.operation(state).advance(Event::Approve, None)
    }
    /// Cancel before dispatch, or record the request and preserve reconciliation.
    pub fn cancel(&mut self, id: &OperationId) -> Result<Phase> {
        let state = self.load(id)?;
        if state.cancellation == 1 || state.phase.transition(Event::Cancel).is_none() {
            return Ok(state.phase);
        }
        self.operation(state).advance(Event::Cancel, None)
    }
    /// Look up the stored phase without advancing the operation.
    pub fn phase(&mut self, id: &OperationId) -> Result<Phase> {
        Ok(self.load(id)?.phase)
    }
    fn load(&mut self, id: &OperationId) -> Result<State<T>> {
        let owner = &self.auth.owner;
        self.auth.check(owner)?;
        let row = self
            .db
            .query_opt(&self.statements.load, &[&owner.tenant.0, &id.0])?
            .ok_or(Error::Missing)?;
        decode_state(&row, owner, id)
    }
    fn operation(&mut self, state: State<T>) -> Operation<'_, T> {
        Operation {
            db: &mut self.db,
            auth: &self.auth,
            sql: &self.statements.advance,
            state,
        }
    }
    /// Resume exactly one step. A stale claim must never cause another send.
    pub fn resume(&mut self, id: &OperationId) -> Result<Phase> {
        let state = self.load(id)?;
        self.resume_loaded(state)
    }
    fn resume_loaded(&mut self, state: State<T>) -> Result<Phase> {
        let mut op = Operation {
            db: &mut self.db,
            auth: &self.auth,
            sql: &self.statements.advance,
            state,
        };
        delivery::resume(&mut op, &mut self.recipient)
    }
    /// Reserve a polling opportunity. Only resume can acquire a dispatch permit.
    pub fn next_due(&mut self) -> Result<Option<OperationId>> {
        let owner = &self.auth.owner;
        self.auth.check(owner)?;
        self.db
            .query_opt(
                include_str!("../sql/next.sql"),
                &[&owner.tenant.0, &owner.subject.0],
            )?
            .map(|r| OperationId::new(r.try_get::<_, String>(0)?))
            .transpose()
    }
}
#[cfg(feature = "blocking")]
struct Operation<'a, T> {
    db: &'a mut Client,
    auth: &'a Authority,
    sql: &'a Statement,
    state: State<T>,
}
#[cfg(feature = "blocking")]
impl<T: Payload> Operation<'_, T> {
    fn advance(&mut self, event: Event, receipt: Option<Receipt<T>>) -> Result<Phase> {
        let cmd = &self.state.command;
        let (next, event) = self.state.changed(self.auth, event, receipt)?;
        let phase = next.phase;
        let affected = self.db.execute(
            self.sql,
            &[
                &cmd.owner.tenant.0,
                &cmd.id.0,
                &self.state.revision,
                &wire::phase::code(phase),
                &wire::encode(&next)?,
                &wire::event(event),
                &wire::encode(&self.state)?,
                &cmd.owner.subject.0,
                &wire::phase::code(self.state.phase),
            ],
        )?;
        if affected != 1 {
            return Err(Error::Stale);
        }
        self.state = next;
        Ok(phase)
    }
}
#[cfg(feature = "blocking")]
impl<T: Payload> Journal for Operation<'_, T> {
    type Command = Command<T>;
    type Receipt = Receipt<T>;
    type Error = Error;
    fn load(&mut self) -> Result<Phase> {
        Ok(self.state.phase)
    }
    fn command(&self) -> &Command<T> {
        &self.state.command
    }
    fn claim(&mut self) -> Result<Claim> {
        match self.advance(Event::Claim, None)? {
            Phase::Sending => Ok(Claim::Acquired),
            phase => Ok(Claim::Stopped(phase)),
        }
    }
    fn lost(&mut self) -> Result<Phase> {
        self.advance(Event::Lost, None)
    }
    fn resolve(&mut self, receipt: Option<Receipt<T>>) -> Result<Phase> {
        let event = match &receipt {
            Some(value) => value.verify(self.command())?,
            None if self.state.phase == Phase::Review => return Ok(Phase::Review),
            None => Event::Missing,
        };
        self.advance(event, receipt)
    }
}

/// Optional ordering for related versioned operations of a single owner.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SequenceStep {
    /// The predecessor has no applied receipt. No new claim was made.
    Blocked {
        /// Current phase of the predecessor.
        predecessor: Phase,
    },
    /// The predecessor was applied and the successor was resumed.
    Resumed(Phase),
}

#[cfg(feature = "blocking")]
impl<T: Payload, R: Recipient<Command<T>, Receipt<T>, Error>> Execution<T, R> {
    /// Gate this dispatch on a specific predecessor and its exact result version.
    /// Use the same dependency at *every* dispatch site, including after a restart.
    /// A blocked command keeps its current state. Never change its expected version.
    pub fn resume_after(
        &mut self,
        id: &OperationId,
        predecessor: &OperationId,
    ) -> Result<SequenceStep> {
        if predecessor == id {
            return Err(Error::Invalid);
        }
        let previous = self.load(predecessor)?;
        if previous.phase != Phase::Applied {
            return Ok(SequenceStep::Blocked {
                predecessor: previous.phase,
            });
        }
        let version = previous.receipt.ok_or(Error::Invalid)?.version;
        let current = self.load(id)?;
        if current.command.expected != version {
            return Err(Error::Mismatch);
        }
        self.resume_loaded(current).map(SequenceStep::Resumed)
    }
}

#[cfg(any(feature = "runtime", feature = "blocking"))]
fn decode_state<T: Payload>(
    row: &tokio_postgres::Row,
    owner: &Owner,
    id: &OperationId,
) -> Result<State<T>> {
    if row.try_get::<_, &str>(0)? != owner.subject.0 {
        return Err(Error::Access);
    }
    let state: State<T> = wire::decode(row.try_get(3)?)?;
    if state.command.owner != *owner
        || state.command.id != *id
        || state.revision < 0
        || state.revision != row.try_get::<_, i64>(1)?
        || wire::phase::code(state.phase) != row.try_get::<_, i16>(2)?
        || state.cancellation > 1
    {
        return Err(Error::Invalid);
    }
    if let Some(ref receipt) = state.receipt {
        receipt.verify(&state.command)?;
        if receipt.outcome != state.phase {
            return Err(Error::Invalid);
        }
    } else if matches!(state.phase, Phase::Applied | Phase::Conflict) {
        return Err(Error::Invalid);
    }
    Ok(state)
}

#[cfg(any(feature = "runtime", feature = "blocking"))]
impl<T: Payload> State<T> {
    fn changed(
        &self,
        auth: &Authority,
        mut event: Event,
        receipt: Option<Receipt<T>>,
    ) -> Result<(Self, Event)> {
        let cmd = &self.command;
        auth.check(&cmd.owner)?;
        if matches!(event, Event::Approve | Event::Claim) && !auth.permits(cmd) {
            event = Event::Block
        }
        if event == Event::Cancel && (auth.access)() != Access::Write {
            return Err(Error::Access);
        }
        let phase = self.phase.transition(event).ok_or(Error::Invalid)?.phase;
        let mut next = self.clone();
        next.revision = next.revision.checked_add(1).ok_or(Error::Invalid)?;
        next.phase = phase;
        next.receipt = receipt;
        if event == Event::Cancel {
            next.cancellation = 1
        }
        Ok((next, event))
    }
}
