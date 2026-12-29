//! Share the domain acceptance predicate across both strategies.
use super::Agent;
use crate::{Component, Error};
use schemars::JsonSchema;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;
use std::sync::Arc;

type Project<I> = dyn Fn(&I) -> Result<Value, Error> + Send + Sync;
/// A hybrid component has no run method until a domain check is supplied.
///
/// ```compile_fail
/// use hybrid_runtime::prelude::*;
/// async fn unverified(agent: Agent) {
///     let review = Component::pure(|blocked: bool| blocked).with_agent(agent);
///     let _ = review.run(true).await;
/// }
/// ```
pub struct Advised<I, O> {
    project: Arc<Project<I>>,
    rules: Component<I, O>,
    agent: Agent,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
/// Why the accepted result came from the model or the local rule.
pub enum DecisionSource {
    /// The application accepted the model proposal.
    Model,
    /// The provider was unavailable and the local rule supplied the result.
    Unavailable,
    /// The provider returned invalid output and the local rule supplied the result.
    Malformed,
    /// The acceptance predicate rejected the proposal and accepted the local result.
    Rejected,
}
#[derive(Debug)]
/// A checked decision together with the reason for choosing it.
pub struct Resolution<T> {
    /// Value accepted by the application's predicate.
    pub value: T,
    /// Origin of the value or reason the local fallback ran.
    pub source: DecisionSource,
}
impl<
        I: Clone + Serialize + Send + Sync + 'static,
        O: DeserializeOwned + JsonSchema + Send + 'static,
    > Component<I, O>
{
    /// Only pass input the model is authorized to see. The local rule is the fallback.
    pub fn with_agent(self, agent: Agent) -> Advised<I, O> {
        Advised {
            rules: self,
            agent,
            project: Arc::new(|input| serde_json::to_value(input).map_err(|_| Error::InvalidInput)),
        }
    }
}
impl<
        I: Clone + Serialize + Send + Sync + 'static,
        O: DeserializeOwned + JsonSchema + Send + 'static,
    > Advised<I, O>
{
    /// Expose only selected fields. Local rules and validation still see the original input.
    pub fn project<P: Serialize>(
        mut self,
        project: impl Fn(&I) -> P + Send + Sync + 'static,
    ) -> Self {
        self.project = Arc::new(move |input| {
            serde_json::to_value(project(input)).map_err(|_| Error::InvalidInput)
        });
        self
    }
    /// Check both model and fallback results. Use Self::reporting to keep the selection reason.
    pub fn validate(
        self,
        accept: impl Fn(&I, &O) -> bool + Send + Sync + 'static,
    ) -> Component<I, O> {
        let detailed = self.reporting(accept);
        Component::build(detailed.policy.clone(), move |ctx, input| {
            let task = detailed.clone();
            Box::pin(async move { Ok(task.invoke(&ctx, input).await?.value) })
        })
    }
    /// Report why the local strategy ran. Permission errors, refusals, cancellation,
    /// exhaustion and tool errors never re-enter through fallback.
    pub fn reporting(
        self,
        accept: impl Fn(&I, &O) -> bool + Send + Sync + 'static,
    ) -> Component<I, Resolution<O>> {
        let Self {
            rules,
            agent,
            project,
        } = self;
        let agent = Arc::new(agent);
        let accept = Arc::new(accept);
        Component::build(rules.policy.clone(), move |ctx, input: I| {
            let (rules, agent, accept, project) = (
                rules.clone(),
                agent.clone(),
                accept.clone(),
                project.clone(),
            );
            Box::pin(async move {
                let (c, permit) = ctx.restricted(&agent.model.policy)?;
                let source = match c.wait(agent.decide::<O>(&c, project(&input)?)).await {
                    Ok(value) if accept(&input, &value) => {
                        return Ok(Resolution {
                            value,
                            source: DecisionSource::Model,
                        })
                    }
                    Ok(_) => DecisionSource::Rejected,
                    Err(Error::Unavailable) => DecisionSource::Unavailable,
                    Err(Error::InvalidOutput) => DecisionSource::Malformed,
                    Err(error) => return Err(error),
                };
                drop(permit);
                let value = rules.invoke(&ctx, input.clone()).await?;
                if !accept(&input, &value) {
                    return Err(Error::Rejected);
                }
                Ok(Resolution { value, source })
            })
        })
    }
}
