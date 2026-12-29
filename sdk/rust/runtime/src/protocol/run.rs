use super::{Event, Intent, Limits, Outcome, Proposal, Receipt, RunError};
use hybrid_core::run::Machine;

/// Idempotency key scoped to one run.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct MessageId(pub u64);

/// Expected position in one run, distinct from a message id.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct Revision(pub u64);

/// A bounded investigation for one owner and one immutable snapshot.
///
/// The application supplies a finite set of actions, a deterministic acceptance
/// function and trusted readers. Only the choice of a proposal is delegated.
/// Use immutable value types with stable equality for the actions, observations
/// and results. The run is in memory and has no implicit retries or I/O.
///
/// ```
/// use hybrid_runtime::protocol::{Limits, Outcome, Proposal, Run};
///
/// let limits = Limits { decisions: 2, reads: 1, models: 0 };
/// let mut run = Run::new(limits, ["waits"], |seen, result| {
///     seen.contains(&(*result, true))
/// });
/// let result = run.execute(
///     |seen| match seen.first() {
///         None => Proposal::Read("waits"),
///         Some((key, _)) => Proposal::Finish(*key),
///     },
///     |key| key == "waits",
/// )?;
/// assert_eq!(result, Outcome::Finished("waits"));
/// # Ok::<(), hybrid_runtime::protocol::RunError>(())
/// ```
pub struct Run<A, O, T> {
    machine: Machine<A, O, T>,
    delegation_started: bool,
}

impl<A: Clone + Eq, O: Clone + Eq, T: Clone + Eq> Run<A, O, T> {
    /// Start a run with a fixed action scope and a trusted, pure acceptance policy.
    pub fn new(
        limits: Limits,
        allowed: impl IntoIterator<Item = A>,
        accept: impl Fn(&[(A, O)], &T) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            machine: Machine::new(limits, allowed.into_iter().collect(), accept),
            delegation_started: false,
        }
    }

    // A Session borrows the run. Dropping that borrow must not refresh its ceiling.
    pub(crate) fn begin_delegation(&mut self) -> Result<(), RunError> {
        if self.delegation_started {
            return Err(RunError::UnexpectedEvent);
        }
        self.delegation_started = true;
        Ok(())
    }

    /// The version used for message delivery and intent correlation.
    pub fn revision(&self) -> u64 {
        self.machine.revision()
    }

    /// Capture the expected position before an asynchronous dispatch.
    pub fn position(&self) -> Revision {
        Revision(self.revision())
    }

    /// Whether this run is still waiting for the given intent revision.
    /// Check before dispatch after handling any intervening control events.
    /// This does not replace authorization or a durable claim.
    pub fn is_pending(&self, revision: u64) -> bool {
        self.revision() == revision && matches!(self.outcome(), Outcome::Waiting)
    }

    /// Current allowances for the entire run, independent of strategy.
    pub fn remaining(&self) -> Limits {
        self.machine.remaining()
    }

    /// Accepted observations in order. Intended for trusted application code.
    pub fn observations(&self) -> &[(A, O)] {
        self.machine.observations()
    }

    /// Current disposition, even after an old message was replayed.
    pub fn outcome(&self) -> &Outcome<T> {
        self.machine.outcome()
    }

    /// Apply a fresh local event at the current revision. Use [Self::deliver] for retries.
    ///
    /// # Errors
    /// Returns [RunError] on incompatible phase, model limit or closed run.
    pub fn step(&mut self, event: Event<A, O, T>) -> Result<Receipt<A, T>, RunError> {
        self.machine.apply(None, self.revision(), event)
    }

    /// Deliver an event with a stable message ID scoped to this run.
    /// Repeating an accepted event returns its prior disposition without new work.
    ///
    /// # Errors
    /// Returns [RunError] on ID conflict, stale revision, or invalid transition.
    ///
    /// ```compile_fail
    /// use hybrid_runtime::protocol::{Run, Revision, MessageId, Event};
    /// fn wrong(run: &mut Run<(), (), ()>) {
    ///     let _ = run.deliver(Revision(2), MessageId(3), Event::Cancel);
    /// }
    /// ```
    pub fn deliver(
        &mut self,
        id: MessageId,
        expected_revision: Revision,
        event: Event<A, O, T>,
    ) -> Result<Receipt<A, T>, RunError> {
        self.machine.apply(Some(id.0), expected_revision.0, event)
    }

    /// Drive local rules and synchronous snapshot reads until termination.
    /// Can continue a previous strategy's run with the same observations and limits.
    /// Callbacks must return promptly. Use [Self::step] for an asynchronous host.
    ///
    /// # Errors
    /// Returns [RunError::UnexpectedEvent] if an earlier intent still needs a reply.
    pub fn execute(
        &mut self,
        mut choose: impl FnMut(&[(A, O)]) -> Proposal<A, T>,
        mut read: impl FnMut(A) -> O,
    ) -> Result<Outcome<T>, RunError> {
        loop {
            match self.outcome() {
                Outcome::Waiting => return Err(RunError::UnexpectedEvent),
                Outcome::Finished(_) | Outcome::Stopped(_) => return Ok(self.outcome().clone()),
                Outcome::Ready | Outcome::Rejected(_) => {}
            }
            let proposal = choose(self.observations());
            let receipt = self.step(Event::Propose(proposal))?;
            if let Some(Intent::Read(action)) = receipt.intent {
                let value = read(action);
                let _observed = self.step(Event::Observed {
                    request: receipt.revision,
                    value,
                })?;
            }
        }
    }
}
