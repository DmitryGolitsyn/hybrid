//! Shared value contract for a bounded, single-flight investigation.
#![deny(missing_docs)]

/// Independent allowances. Each decision consumes exactly one decision slot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Limits {
    /// Number of choices, including rejected and missing proposals.
    pub decisions: u32,
    /// Number of permitted read intents.
    pub reads: u32,
    /// Number of choices that may be delegated to a model.
    pub models: u32,
}

/// A candidate from a rule, an agent or a decoded model response.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Proposal<A, T> {
    /// Request a single observation.
    Read(A),
    /// Submit a result to the application's acceptance policy.
    Finish(T),
    /// Malformed or unrecognised output. Still consumes a decision.
    Invalid,
}

/// Trusted input to a single run. Only proposals may come from a strategy.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Event<A, O, T> {
    /// Submit a local strategy's choice.
    Propose(Proposal<A, T>),
    /// Reserve one decision and one attempt before requesting a model reply.
    RequestModel,
    /// Return a decoded proposal or report a lost response using None.
    ModelReply {
        /// Revision which issued the model intent.
        request: u64,
        /// Output of the model adapter.
        proposal: Option<Proposal<A, T>>,
    },
    /// Deliver the value read from the pinned input.
    Observed {
        /// Revision which issued the read intent.
        request: u64,
        /// Observation from the trusted reader.
        value: O,
    },
    /// A local choice breached the role scope. Charge one decision and deny.
    RefuseChoice,
    /// Stop issuing work.
    Cancel,
    /// The authorization was revoked.
    Deny,
    /// The trusted host reports expiration.
    Deadline,
}

/// Work requested from the host. The receipt revision identifies this request.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Intent<A> {
    /// Read one allowed action from the snapshot.
    Read(A),
    /// Ask for one proposal.
    AskModel,
}

/// Reason why a proposal did not lead to work or acceptance.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Rejection {
    /// No response was available.
    MissingReply,
    /// The proposal could not be decoded.
    Invalid,
    /// The action has already been observed.
    Repeat,
    /// The result failed the application's acceptance policy.
    Unsupported,
}

/// Terminal reasons other than an accepted result.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Stop {
    /// No choice remains.
    DecisionLimit,
    /// A new read would exceed the allowance.
    ReadLimit,
    /// Two consecutive proposals failed to advance the investigation.
    NoProgress,
    /// The host cancelled the run.
    Cancelled,
    /// Scope violation or revoked permission.
    Denied,
    /// Deadline reached.
    Deadline,
}

/// Disposition of a transition.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Outcome<T> {
    /// A new decision may be made.
    Ready,
    /// The host owes one response.
    Waiting,
    /// Another choice is allowed after rejection.
    Rejected(Rejection),
    /// The goal policy accepted this result.
    Finished(T),
    /// No more work may be issued.
    Stopped(Stop),
}

impl<T> Outcome<T> {
    /// True if further decisions are forbidden.
    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Finished(_) | Self::Stopped(_))
    }
}

/// Acknowledgement of an accepted message. On replay the outcome is historical.
#[must_use = "check the receipt for work and terminal outcomes"]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Receipt<A, T> {
    /// Revision at which the message was first accepted.
    pub revision: u64,
    /// True if the message had already been accepted.
    pub duplicate: bool,
    /// Disposition at the time of acceptance.
    pub outcome: Outcome<T>,
    /// Only newly issued work. Always absent on duplicate delivery.
    pub intent: Option<Intent<A>>,
}

/// Protocol errors leave the run unchanged.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RunError {
    /// Same accepted message ID with a different event.
    Conflict,
    /// Optimistic revision check failed.
    StaleRevision,
    /// The requested operation does not match the outstanding intent.
    UnexpectedEvent,
    /// No model attempts remain. A local strategy may still propose a step.
    ModelLimit,
    /// The run is terminal.
    Closed,
}

impl std::fmt::Display for RunError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Conflict => "message ID already used for a different event",
            Self::StaleRevision => "unexpected run revision",
            Self::UnexpectedEvent => "event does not match the run phase or request",
            Self::ModelLimit => "model attempt limit reached",
            Self::Closed => "run is closed",
        })
    }
}

impl std::error::Error for RunError {}
