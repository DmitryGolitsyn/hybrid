//! Recover one durable effect using a journal and a recipient bound to one operation.
//! The journal owns the authenticated scope, current revision and immutable command.
//! Storage adapters implement the atomic steps using [Phase::transition].
pub use hybrid_core::delivery::{Change, Event, Next, Outbox, Phase};

/// Result of an atomic dispatch attempt.
pub enum Claim {
    /// Current authority checked, Claim committed and outbox consumed by this caller.
    Acquired,
    /// Another worker won or permission was refused. Return the latest phase.
    Stopped(Phase),
}

/// A response observed by the adapter. Transport errors may also be propagated
/// directly, leaving Sending durable for the next resume.
pub enum Reply<R> {
    /// The recipient returned its durable receipt.
    Confirmed(R),
    /// The sender cannot prove what happened.
    Lost,
}

/// One operation in a durable journal. Each commit compares the expected revision,
/// updates phase, history and outbox together, and returns the persisted phase.
/// Report a stale revision as an error or return the winner without issuing a permit.
pub trait Journal {
    /// Immutable approved command including its stable identity.
    type Command;
    /// Authoritative result including the original identity.
    type Receipt;
    /// Adapter errors, including storage and transport failures.
    type Error;
    /// Load the current phase from storage.
    fn load(&mut self) -> Result<Phase, Self::Error>;
    /// Command for the loaded revision.
    fn command(&self) -> &Self::Command;
    /// Atomically recheck eligibility and try to consume the pending job.
    fn claim(&mut self) -> Result<Claim, Self::Error>;
    /// Record a lost response. Preserve late cancellation requests.
    fn lost(&mut self) -> Result<Phase, Self::Error>;
    /// Check identity, commit the actual result or record missing evidence as Review.
    fn resolve(&mut self, receipt: Option<Self::Receipt>) -> Result<Phase, Self::Error>;
}

/// Writes must atomically deduplicate the exact command and store a receipt.
/// Status reads never cause a write.
pub trait Recipient<C, R, E> {
    /// Deliver once after a successful claim.
    fn send(&mut self, command: &C) -> Result<Reply<R>, E>;
    /// Look up the original receipt under the current authority.
    fn lookup(&mut self, command: &C) -> Result<Option<R>, E>;
}

/// Run at most one send or one status check. Safe to re-enter after a crash.
/// # Errors
/// Propagates storage, access and transport errors. Reload before continuing.
pub fn resume<J: Journal>(
    journal: &mut J,
    recipient: &mut impl Recipient<J::Command, J::Receipt, J::Error>,
) -> Result<Phase, J::Error> {
    let phase = journal.load()?;
    match phase.next_step() {
        Next::Idle => return Ok(phase),
        Next::Claim => {
            return match journal.claim()? {
                Claim::Stopped(current) => Ok(current),
                Claim::Acquired => match recipient.send(journal.command())? {
                    Reply::Confirmed(receipt) => journal.resolve(Some(receipt)),
                    Reply::Lost => journal.lost(),
                },
            }
        }
        Next::Recover => {
            let current = journal.lost()?;
            if current.next_step() != Next::Lookup {
                return Ok(current);
            }
        }
        Next::Lookup => (),
    }
    let receipt = recipient.lookup(journal.command())?;
    journal.resolve(receipt)
}
