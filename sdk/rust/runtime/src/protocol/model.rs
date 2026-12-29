//! Optional delegation. The application owns the provider and the evidence projection.
//! A session borrows one run for the whole model phase. Local rules can then take over.

use super::{Event, Intent, Outcome, Proposal, Run, RunError};
pub use hybrid_core::meter::{MicroUsd, Reservation, Settlement, Tariff, Tokens};
use std::time::{Duration, Instant};

/// Pricing and bounds, pinned for the entire model phase.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Budget {
    /// Maximum total spend for this model phase.
    pub ceiling: MicroUsd,
    /// Price per thousand tokens.
    pub tariff: Tariff,
    /// Upper bound for one attempt.
    pub limit: Tokens,
    /// Deadline per call, also enforced by the transport.
    pub timeout: Duration,
}

impl Budget {
    /// A bounded local provider with no token charges. Remote billing needs an explicit tariff.
    pub fn local(limit: Tokens, timeout: Duration) -> Self {
        Self {
            ceiling: MicroUsd(0),
            tariff: Tariff {
                input: MicroUsd(0),
                output: MicroUsd(0),
            },
            limit,
            timeout,
        }
    }
}

/// One normalized response. Only proposals can cross the strategy boundary.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Response<A, T> {
    /// Parsed proposal or Invalid. Missing usage keeps the reservation.
    Answer {
        /// Closed domain proposal.
        proposal: Proposal<A, T>,
        /// Authoritative usage if available.
        usage: Option<Tokens>,
    },
    /// Lost response or transport failure.
    Unavailable,
    /// Discard a late response and stop the run.
    Deadline,
}

/// Implement once per provider. The adapter must not retry or exceed the deadline.
pub trait Model<A, O, T> {
    /// Inspect only permitted facts and propose a single next step.
    fn propose(&mut self, seen: &[(A, O)], limit: Tokens, timeout: Duration) -> Response<A, T>;
}

/// A trusted reader can terminate the run without inventing evidence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReadStop {
    /// The caller stopped waiting.
    Cancelled,
    /// The end-to-end deadline expired.
    Deadline,
    /// Read permission was revoked.
    Denied,
}

/// Normalized model turn, including any trusted snapshot observation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Turn<A, O, T> {
    /// Provider answer, never a trusted host event.
    pub response: Response<A, T>,
    /// Completed read, absent when skipped or interrupted.
    pub observed: Option<(A, O)>,
    /// Accounting for this attempt.
    pub settlement: Settlement,
    /// Cause of a requested read that never supplied a fact.
    pub interrupted: Option<ReadStop>,
    /// Disposition after any observation.
    pub outcome: Outcome<T>,
}

type Admission<A, O, T> = (Turn<A, O, T>, Option<A>);

/// One bounded phase per run. A second consult or replay on the same run
/// returns UnexpectedEvent before any model call, even on a new session.
/// After handoff use Run::execute for local rules.
pub struct Session<'a, A, O, T> {
    run: &'a mut Run<A, O, T>,
    budget: Budget,
    remaining: MicroUsd,
    delegated: bool,
}

impl<'a, A: Clone + Eq, O: Clone + Eq, T: Clone + Eq> Session<'a, A, O, T> {
    /// Bind one budget for the entire delegation. No external call on construction.
    pub fn new(run: &'a mut Run<A, O, T>, budget: Budget) -> Self {
        Self {
            run,
            budget,
            remaining: budget.ceiling,
            delegated: true,
        }
    }

    /// Collect typed turns until termination or handoff. No hidden retries.
    /// # Errors
    /// Returns a protocol error for an incompatible run phase.
    pub fn consult(
        &mut self,
        model: &mut impl Model<A, O, T>,
        mut read: impl FnMut(A) -> O,
    ) -> Result<Vec<Turn<A, O, T>>, RunError> {
        self.run.begin_delegation()?;
        let mut turns = Vec::new();
        let budget = self.budget;
        while let Some(hold) = self.reserve() {
            let ask = self.run.step(Event::RequestModel)?;
            let start = Instant::now();
            let response = model.propose(self.run.observations(), budget.limit, budget.timeout);
            let response = if start.elapsed() >= budget.timeout {
                Response::Deadline
            } else {
                response
            };
            turns.push(self.resolve(ask.revision, hold, response, |action| Ok(read(action)))?);
        }
        Ok(turns)
    }

    /// Consult an async provider with the same accounting and replay contract.
    /// The provider enforces the supplied per-call timeout. Use hybrid-runtime
    /// for preemption on Tokio. Dropping this future discards the in-flight run.
    pub async fn consult_async(
        &mut self,
        mut propose: impl AsyncFnMut(&[(A, O)], Tokens, Duration) -> Response<A, T>,
        mut read: impl FnMut(A) -> O,
    ) -> Result<Vec<Turn<A, O, T>>, RunError> {
        self.run.begin_delegation()?;
        let mut turns = Vec::new();
        let budget = self.budget;
        while let Some(hold) = self.reserve() {
            let ask = self.run.step(Event::RequestModel)?;
            let start = Instant::now();
            let response = propose(self.run.observations(), budget.limit, budget.timeout).await;
            let response = if start.elapsed() >= budget.timeout {
                Response::Deadline
            } else {
                response
            };
            turns.push(self.resolve(ask.revision, hold, response, |action| Ok(read(action)))?);
        }
        Ok(turns)
    }

    /// Poll the provider and the admitted reader asynchronously. The host bounds each wait.
    /// No read occurs until the core accepts its action, budget and correlation.
    pub async fn consult_io<
        P: std::future::Future<Output = Response<A, T>>,
        R: std::future::Future<Output = Result<O, ReadStop>>,
    >(
        &mut self,
        mut propose: impl FnMut(&[(A, O)], Tokens, Duration) -> P,
        mut read: impl FnMut(A) -> R,
    ) -> Result<Vec<Turn<A, O, T>>, RunError> {
        self.run.begin_delegation()?;
        let mut turns = Vec::new();
        let budget = self.budget;
        while let Some(hold) = self.reserve() {
            let ask = self.run.step(Event::RequestModel)?;
            let start = Instant::now();
            let response = propose(self.run.observations(), budget.limit, budget.timeout).await;
            let response = if start.elapsed() >= budget.timeout {
                Response::Deadline
            } else {
                response
            };
            let (mut turn, intent) = self.admit(ask.revision, hold, response)?;
            if let Some(key) = intent {
                let value = read(key.clone()).await;
                self.complete(&mut turn, key, value)?;
            }
            turns.push(turn);
        }
        Ok(turns)
    }

    /// Reapply recorded answers and observations. No reader or provider is accepted.
    /// Discard the replay run on any mismatch.
    /// # Errors
    /// Returns UnexpectedEvent on drift, missing or surplus turns.
    pub fn replay(&mut self, turns: &[Turn<A, O, T>]) -> Result<(), RunError> {
        self.run.begin_delegation()?;
        for turn in turns {
            let hold = self.reserve().ok_or(RunError::UnexpectedEvent)?;
            let ask = self.run.step(Event::RequestModel)?;
            let (mut actual, intent) = self.admit(ask.revision, hold, turn.response.clone())?;
            if let Some(action) = intent {
                let value = match (&turn.observed, turn.interrupted) {
                    (Some((key, value)), None) if *key == action => Ok(value.clone()),
                    (None, Some(reason)) => Err(reason),
                    _ => return Err(RunError::UnexpectedEvent),
                };
                self.complete(&mut actual, action, value)?;
            }
            if actual != *turn {
                return Err(RunError::UnexpectedEvent);
            }
        }
        if self.reserve().is_some() {
            return Err(RunError::UnexpectedEvent);
        }
        Ok(())
    }

    fn reserve(&self) -> Option<Reservation> {
        if !self.delegated
            || self.run.outcome().is_terminal()
            || self.run.remaining().models == 0
            || self.budget.timeout.is_zero()
            || self.budget.limit.input == 0
            || self.budget.limit.output == 0
        {
            return None;
        }
        Reservation::new(self.remaining, self.budget.tariff, self.budget.limit)
    }

    fn resolve(
        &mut self,
        request: u64,
        hold: Reservation,
        response: Response<A, T>,
        read: impl FnOnce(A) -> Result<O, RunError>,
    ) -> Result<Turn<A, O, T>, RunError> {
        let (mut turn, intent) = self.admit(request, hold, response)?;
        if let Some(key) = intent {
            let value = read(key.clone())?;
            self.complete(&mut turn, key, Ok(value))?;
        }
        Ok(turn)
    }

    fn complete(
        &mut self,
        turn: &mut Turn<A, O, T>,
        key: A,
        value: Result<O, ReadStop>,
    ) -> Result<(), RunError> {
        let event = match value {
            Ok(value) => {
                turn.observed = Some((key, value.clone()));
                Event::Observed {
                    request: self.run.revision(),
                    value,
                }
            }
            Err(reason) => {
                turn.interrupted = Some(reason);
                match reason {
                    ReadStop::Denied => Event::Deny,
                    ReadStop::Cancelled => Event::Cancel,
                    ReadStop::Deadline => Event::Deadline,
                }
            }
        };
        turn.outcome = self.run.step(event)?.outcome;
        Ok(())
    }

    fn admit(
        &mut self,
        request: u64,
        hold: Reservation,
        response: Response<A, T>,
    ) -> Result<Admission<A, O, T>, RunError> {
        let usage = match &response {
            Response::Answer { usage, .. } => *usage,
            _ => None,
        };
        let settlement = hold.settle(usage);
        self.remaining = settlement.remaining;
        self.delegated = settlement.charge.is_some();
        let event = match &response {
            Response::Deadline => Event::Deadline,
            Response::Answer { proposal, .. } if usage.is_none() || self.delegated => {
                Event::ModelReply {
                    request,
                    proposal: Some(proposal.clone()),
                }
            }
            _ => Event::ModelReply {
                request,
                proposal: None,
            },
        };
        let reply = self.run.step(event)?;
        if matches!(reply.outcome, Outcome::Rejected(_)) {
            self.delegated = false;
        }
        let intent = match reply.intent {
            Some(Intent::Read(key)) => Some(key),
            _ => None,
        };
        Ok((
            Turn {
                response,
                observed: None,
                interrupted: None,
                settlement,
                outcome: reply.outcome,
            },
            intent,
        ))
    }
}
