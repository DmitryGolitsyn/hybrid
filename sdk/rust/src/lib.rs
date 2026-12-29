//! Hybrid brings typed rules, event handlers and bounded agents into one Rust application.
//! Start with the prelude for applications. Protocol types also work without Tokio.
//!
//! ```
//! use hybrid::{BudgetExceeded, StepBudget};
//!
//! let budget = StepBudget::new(3).spend(1)?;
//! assert_eq!(budget.remaining(), 2);
//! assert_eq!(budget.spend(3), Err(BudgetExceeded));
//! # Ok::<(), BudgetExceeded>(())
//! ```
#![cfg_attr(feature = "runtime", doc = include_str!("../README.md"))]
#![forbid(unsafe_code)]
#![deny(missing_docs)]

/// A local immutable value. Copies cannot enforce a shared run limit.
#[must_use = "use the returned budget for the next step"]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StepBudget(u32);

impl StepBudget {
    /// Set a finite limit. Zero permits no positive charge.
    pub const fn new(steps: u32) -> Self {
        Self(steps)
    }

    /// The number of steps still available.
    pub const fn remaining(self) -> u32 {
        self.0
    }

    /// Return the new balance. Spending zero preserves the balance.
    ///
    /// # Errors
    /// Returns [BudgetExceeded] if the request exceeds the available steps.
    pub fn spend(self, steps: u32) -> Result<Self, BudgetExceeded> {
        hybrid_core::spend(self.0, steps)
            .map(Self)
            .map_err(|hybrid_core::Exhausted| BudgetExceeded)
    }
}

/// The requested charge exceeds the remaining budget.
#[derive(Debug, PartialEq, Eq)]
pub struct BudgetExceeded;

impl std::fmt::Display for BudgetExceeded {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("step budget exceeded")
    }
}

impl std::error::Error for BudgetExceeded {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn common_cases() {
        for line in include_str!("../tests/data/budget.tsv").lines() {
            let mut fields = line.split('\t');
            let initial = fields.next().unwrap().parse().unwrap();
            let requested = fields.next().unwrap().parse().unwrap();
            let expected = match fields.next().unwrap() {
                "exceeded" => Err(BudgetExceeded),
                value => Ok(value.parse().unwrap()),
            };
            let budget = StepBudget::new(initial);
            assert_eq!(
                budget.spend(requested).map(StepBudget::remaining),
                expected,
                "{line}"
            );
            assert_eq!(budget.remaining(), initial);
        }
    }
}

pub use hybrid_runtime::protocol::{
    coordination, model, Event, Intent, Limits, MessageId, Outcome, Proposal, Receipt, Rejection,
    Revision, Run, RunError, Stop,
};

pub mod delivery;
/// Bounded, per-owner scheduling of work hints.
pub mod fair_queue;

#[cfg(feature = "chat")]
pub use hybrid_runtime::chat;
#[cfg(feature = "http")]
pub use hybrid_runtime::service;
#[cfg(feature = "runtime")]
pub use hybrid_runtime::{
    self as runtime, prelude, Activity, App, Component, Decision, Error, Flow, Limit, Policy,
    Runtime, RuntimeError, Scope, Subscriber, Task, Team,
};
#[cfg(feature = "provider")]
pub use hybrid_runtime::{provider, tool, Advised, Agent, DecisionSource, Model, Resolution, Tool};
