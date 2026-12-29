//! One-shot application API. Keep using Scope::execute and consult_io for custom protocols.
use crate::protocol::{model::Turn, Outcome, Proposal, Run};
use crate::{RuntimeError, Scope};
use std::future::Future;
#[cfg(feature = "chat")]
use {crate::chat::Advisor, crate::protocol::model::Budget};

/// Accepted outcome and the complete delegated phase, including rejected proposals.
#[must_use]
pub struct Decision<A, O, T> {
    /// Final state of the run, including domain stops.
    pub outcome: Outcome<T>,
    /// Recorded model turns and the observations obtained during this decision.
    pub turns: Vec<Turn<A, O, T>>,
}
impl<A, O, T> Decision<A, O, T> {
    /// True only when a read proposed by the model produced a trusted observation.
    pub fn model_read(&self) -> bool {
        self.turns.iter().any(|turn| turn.observed.is_some())
    }
}

#[cfg(feature = "chat")]
struct Advice<'a, A, O, T> {
    advisor: &'a Advisor<A, T>,
    budget: Budget,
    prompt: Box<Prompt<'a, A, O>>,
}
#[cfg(feature = "chat")]
type Prompt<'a, A, O> = dyn Fn(&[(A, O)]) -> String + Send + Sync + 'a;

/// A fresh run, local strategy and optional advisor. Consumed on execution.
#[must_use]
pub struct Task<'a, A, O, T, F> {
    scope: &'a Scope,
    run: Run<A, O, T>,
    rules: F,
    #[cfg(feature = "chat")]
    advice: Option<Advice<'a, A, O, T>>,
}
impl Scope {
    /// The local policy also handles model rejection or unavailability.
    pub fn task<A, O, T, F: FnMut(&[(A, O)]) -> Proposal<A, T>>(
        &self,
        run: Run<A, O, T>,
        rules: F,
    ) -> Task<'_, A, O, T, F> {
        Task {
            scope: self,
            run,
            rules,
            #[cfg(feature = "chat")]
            advice: None,
        }
    }
}
impl<'a, A: Clone + Eq, O: Clone + Eq, T: Clone + Eq, F: FnMut(&[(A, O)]) -> Proposal<A, T>>
    Task<'a, A, O, T, F>
{
    /// Only project observations the provider is allowed to see.
    #[cfg(feature = "chat")]
    pub fn with_model(
        mut self,
        advisor: &'a Advisor<A, T>,
        budget: Budget,
        prompt: impl Fn(&[(A, O)]) -> String + Send + Sync + 'a,
    ) -> Self {
        self.advice = Some(Advice {
            advisor,
            budget,
            prompt: Box::new(prompt),
        });
        self
    }
    /// Reuse observations, reader, limits and deadline for both strategies.
    /// Use a domain Result as O for fallible sources. A stopped run never restarts.
    pub async fn run<R: Future<Output = O>>(
        mut self,
        reader: impl FnMut(A) -> R,
    ) -> Result<Decision<A, O, T>, RuntimeError> {
        #[cfg(feature = "chat")]
        let (reader, turns) = {
            let mut reader = reader;
            let turns = if let Some(advice) = self.advice {
                advice
                    .advisor
                    .consult(
                        self.scope,
                        &mut self.run,
                        advice.budget,
                        advice.prompt,
                        |key| {
                            let value = reader(key);
                            async move { Ok(value.await) }
                        },
                    )
                    .await?
            } else {
                Vec::new()
            };
            (reader, turns)
        };
        #[cfg(not(feature = "chat"))]
        let turns = Vec::new();
        let outcome = if self.run.outcome().is_terminal() {
            self.run.outcome().clone()
        } else {
            self.scope
                .execute(&mut self.run, self.rules, reader)
                .await?
        };
        Ok(Decision { outcome, turns })
    }
}
