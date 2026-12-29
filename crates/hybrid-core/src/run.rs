//! Single-owner reducer. All protocol checks precede mutation.
use crate::protocol::*;
use std::collections::BTreeMap;

type Accept<A, O, T> = Box<dyn Fn(&[(A, O)], &T) -> bool + Send + Sync>;

struct Accepted<A, O, T> {
    event: Event<A, O, T>,
    revision: u64,
    outcome: Outcome<T>,
}

/// Single-owner state machine for proposals, observations and accepted outcomes.
pub struct Machine<A, O, T> {
    allowed: Vec<A>,
    accept: Accept<A, O, T>,
    remaining: Limits,
    observations: Vec<(A, O)>,
    revision: u64,
    outcome: Outcome<T>,
    rejected: bool,
    pending: Option<Intent<A>>,
    inbox: BTreeMap<u64, Accepted<A, O, T>>,
}

// The plan contains only the delta. Never copy the run's history per transition.
struct Plan<A, O, T> {
    remaining: Limits,
    outcome: Outcome<T>,
    intent: Option<Intent<A>>,
    observation: Option<(A, O)>,
}

impl<A: Clone + Eq, O: Clone + Eq, T: Clone + Eq> Machine<A, O, T> {
    /// Start a run with finite limits, allowed reads and a deterministic acceptance predicate.
    pub fn new(
        limits: Limits,
        allowed: Vec<A>,
        accept: impl Fn(&[(A, O)], &T) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            allowed,
            accept: Box::new(accept),
            remaining: limits,
            observations: Vec::new(),
            revision: 0,
            outcome: if limits.decisions == 0 {
                Outcome::Stopped(Stop::DecisionLimit)
            } else {
                Outcome::Ready
            },
            rejected: false,
            pending: None,
            inbox: BTreeMap::new(),
        }
    }

    /// Return the remaining limits after the last accepted transition.
    pub fn remaining(&self) -> Limits {
        self.remaining
    }
    /// Read the revision expected by the next transition.
    pub fn revision(&self) -> u64 {
        self.revision
    }
    /// Borrow accepted observations in run order.
    pub fn observations(&self) -> &[(A, O)] {
        &self.observations
    }
    /// Inspect the current result or reason the run stopped.
    pub fn outcome(&self) -> &Outcome<T> {
        &self.outcome
    }

    // Local calls have no delivery identity. External IDs are scoped to this machine.
    /// Validate and apply one event. Replaying a known revision requires the same event.
    pub fn apply(
        &mut self,
        id: Option<u64>,
        expected: u64,
        event: Event<A, O, T>,
    ) -> Result<Receipt<A, T>, RunError> {
        if let Some(receipt) = self.preflight(id, expected, &event)? {
            return Ok(receipt);
        }
        let plan = self.plan(&event)?;
        // At most three transitions per u32 decision plus one stop.
        self.revision += 1;
        self.remaining = plan.remaining;
        self.pending = plan.intent.clone();
        self.outcome = plan.outcome.clone();
        // Waiting for a model does not itself constitute progress.
        if plan.observation.is_some() {
            self.rejected = false;
        }
        if matches!(plan.outcome, Outcome::Rejected(_)) {
            self.rejected = true;
        }
        if let Some(value) = plan.observation {
            self.observations.push(value);
        }
        if let Some(key) = id {
            self.inbox.insert(
                key,
                Accepted {
                    event,
                    revision: self.revision,
                    outcome: self.outcome.clone(),
                },
            );
        }
        Ok(Receipt {
            revision: self.revision,
            duplicate: false,
            outcome: plan.outcome,
            intent: plan.intent,
        })
    }

    /// Inspect a delivery before calling a host policy. No changes or reservations.
    /// Apply always rechecks this, including the expected revision.
    pub fn preflight(
        &self,
        id: Option<u64>,
        expected: u64,
        event: &Event<A, O, T>,
    ) -> Result<Option<Receipt<A, T>>, RunError> {
        if let Some(record) = id.and_then(|key| self.inbox.get(&key)) {
            if &record.event != event {
                return Err(RunError::Conflict);
            }
            return Ok(Some(Receipt {
                revision: record.revision,
                duplicate: true,
                outcome: record.outcome.clone(),
                intent: None,
            }));
        }
        if expected != self.revision {
            return Err(RunError::StaleRevision);
        }
        if self.outcome.is_terminal() {
            return Err(RunError::Closed);
        }

        match (event, &self.pending) {
            (Event::Cancel | Event::Deadline | Event::Deny, _) => Ok(None),
            (Event::Propose(_) | Event::RequestModel | Event::RefuseChoice, None) => Ok(None),
            (Event::Observed { request, .. }, Some(Intent::Read(_)))
            | (Event::ModelReply { request, .. }, Some(Intent::AskModel))
                if *request == self.revision =>
            {
                Ok(None)
            }
            _ => Err(RunError::UnexpectedEvent),
        }
    }

    fn plan(&self, event: &Event<A, O, T>) -> Result<Plan<A, O, T>, RunError> {
        let mut plan = Plan {
            remaining: self.remaining,
            outcome: Outcome::Ready,
            intent: None,
            observation: None,
        };
        match (event, &self.pending) {
            (Event::Cancel, _) => plan.outcome = Outcome::Stopped(Stop::Cancelled),
            (Event::Deny, _) => plan.outcome = Outcome::Stopped(Stop::Denied),
            (Event::Deadline, _) => plan.outcome = Outcome::Stopped(Stop::Deadline),
            (Event::RefuseChoice, None) => {
                plan.remaining.decisions =
                    crate::spend(self.remaining.decisions, 1).map_err(|_| RunError::Closed)?;
                plan.outcome = Outcome::Stopped(Stop::Denied);
            }
            (Event::RequestModel, None) => {
                plan.remaining.models =
                    crate::spend(self.remaining.models, 1).map_err(|_| RunError::ModelLimit)?;
                plan.remaining.decisions =
                    crate::spend(self.remaining.decisions, 1).map_err(|_| RunError::Closed)?;
                plan.intent = Some(Intent::AskModel);
            }
            (Event::Propose(proposal), None) => {
                plan.remaining.decisions =
                    crate::spend(self.remaining.decisions, 1).map_err(|_| RunError::Closed)?;
                self.assess(proposal, &mut plan);
            }
            (Event::ModelReply { proposal, .. }, Some(Intent::AskModel)) => {
                if let Some(proposal) = proposal {
                    self.assess(proposal, &mut plan);
                } else {
                    plan.outcome = Outcome::Rejected(Rejection::MissingReply);
                }
            }
            (Event::Observed { value, .. }, Some(Intent::Read(action))) => {
                plan.observation = Some((action.clone(), value.clone()));
            }
            _ => return Err(RunError::UnexpectedEvent),
        }
        if plan.intent.is_some() {
            plan.outcome = Outcome::Waiting;
        } else if matches!(plan.outcome, Outcome::Rejected(_)) && self.rejected {
            plan.outcome = Outcome::Stopped(Stop::NoProgress);
        } else if !plan.outcome.is_terminal() && plan.remaining.decisions == 0 {
            plan.outcome = Outcome::Stopped(Stop::DecisionLimit);
        }
        Ok(plan)
    }

    fn assess(&self, proposal: &Proposal<A, T>, plan: &mut Plan<A, O, T>) {
        match proposal {
            Proposal::Invalid => plan.outcome = Outcome::Rejected(Rejection::Invalid),
            Proposal::Finish(result) => {
                plan.outcome = if (self.accept)(&self.observations, result) {
                    Outcome::Finished(result.clone())
                } else {
                    Outcome::Rejected(Rejection::Unsupported)
                };
            }
            Proposal::Read(action) => {
                if !self.allowed.contains(action) {
                    plan.outcome = Outcome::Stopped(Stop::Denied);
                } else if self.observations.iter().any(|(key, _)| key == action) {
                    plan.outcome = Outcome::Rejected(Rejection::Repeat);
                } else if let Ok(reads) = crate::spend(self.remaining.reads, 1) {
                    plan.remaining.reads = reads;
                    plan.intent = Some(Intent::Read(action.clone()));
                } else {
                    plan.outcome = Outcome::Stopped(Stop::ReadLimit);
                }
            }
        }
    }
}
