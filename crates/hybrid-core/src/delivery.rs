//! Durable delivery of one approved effect. Storage and time live in adapters.

/// Durable knowledge about a single command.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Phase {
    /// Awaiting consent to the exact command.
    Proposed,
    /// Approved, with a pending outbox entry.
    Ready,
    /// The only dispatch permit has been committed.
    Sending,
    /// Delivery may have happened. Only a status read is safe.
    Unknown,
    /// No authoritative answer yet. A later receipt can still resolve this.
    Review,
    /// The recipient committed the requested change.
    Applied,
    /// The expected version was stale.
    Conflict,
    /// The change was refused.
    Denied,
    /// Cancelled before dispatch.
    Cancelled,
}

/// Trusted input to the delivery protocol.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Event {
    /// Exact approval was verified.
    Approve,
    /// Permissions and deadline still allow dispatch.
    Claim,
    /// Consent expired or permission was revoked locally.
    Block,
    /// Dispatch may have occurred.
    Lost,
    /// Status lookup returned no receipt.
    Missing,
    /// Verified success receipt.
    Applied,
    /// Verified stale version receipt.
    Conflict,
    /// Verified refusal receipt.
    Denied,
    /// Stop if possible. After dispatch, record the request only.
    Cancel,
}

/// Outbox change in the same transaction as the journal entry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outbox {
    /// Insert the approved operation once.
    Enqueue,
    /// Consume the unique pending entry.
    Remove,
    /// No change.
    Keep,
}

/// One atomic journal change. Only a winning commit of Claim permits a send.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Change {
    /// New durable knowledge.
    pub phase: Phase,
    /// Matching queue operation.
    pub outbox: Outbox,
}

/// Safe next step on opening a journal entry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Next {
    /// No I/O needed.
    Idle,
    /// Check authority and try to acquire the dispatch permit.
    Claim,
    /// Mark a previous dispatch as uncertain before reconciliation.
    Recover,
    /// Ask for the existing receipt. Never send the command here.
    Lookup,
}

impl Phase {
    /// Determine the safe action on restart.
    pub fn next_step(self) -> Next {
        match self {
            Self::Ready => Next::Claim,
            Self::Sending => Next::Recover,
            Self::Unknown | Self::Review => Next::Lookup,
            _ => Next::Idle,
        }
    }

    /// Reject illegal transitions, including a second claim.
    /// Hosts deduplicate repeated approvals, cancellations and identical receipts.
    pub fn transition(self, event: Event) -> Option<Change> {
        use Phase::*;
        let phase = match (self, event) {
            (Proposed, Event::Approve) => Ready,
            (Ready, Event::Claim) => Sending,
            (Proposed | Ready, Event::Block) => Denied,
            (Proposed | Ready, Event::Cancel) => Cancelled,
            (Sending | Unknown | Review, Event::Cancel) => self,
            (Sending, Event::Lost) => Unknown,
            (Unknown, Event::Missing) => Review,
            (Sending | Unknown | Review, Event::Applied) => Applied,
            (Sending | Unknown | Review, Event::Conflict) => Conflict,
            (Sending | Unknown | Review, Event::Denied) => Denied,
            _ => return None,
        };
        let outbox = match (self, phase) {
            (_, Ready) => Outbox::Enqueue,
            (Ready, _) => Outbox::Remove,
            _ => Outbox::Keep,
        };
        Some(Change { phase, outbox })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_ready_can_be_claimed_and_no_late_path_reopens_it() {
        use Phase::*;
        for phase in [
            Proposed, Ready, Sending, Unknown, Review, Applied, Conflict, Denied, Cancelled,
        ] {
            for event in [
                Event::Approve,
                Event::Claim,
                Event::Block,
                Event::Lost,
                Event::Missing,
                Event::Applied,
                Event::Conflict,
                Event::Denied,
                Event::Cancel,
            ] {
                let transition = phase.transition(event);
                if event == Event::Claim {
                    assert_eq!(transition.is_some(), phase == Ready);
                }
                if matches!(phase, Applied | Conflict | Denied | Cancelled) {
                    assert_eq!(transition, None);
                }
                if let Some(change) = transition {
                    assert_eq!(change.outbox == Outbox::Remove, phase == Ready);
                    assert_eq!(change.outbox == Outbox::Enqueue, change.phase == Ready);
                    if phase != Proposed {
                        assert!(!matches!(change.phase, Proposed | Ready));
                    }
                }
            }
        }
    }
}
