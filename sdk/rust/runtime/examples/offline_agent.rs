//! Exercise model acceptance and fallback with no network or credentials.
use hybrid_runtime::{
    prelude::*,
    provider::{Metadata, Output, Provider, Request},
    DecisionSource,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize)]
struct Incident {
    severity: Severity,
    internal_ticket: String,
}
#[derive(Clone, Copy, Serialize)]
enum Severity {
    Critical,
    Minor,
}
#[derive(Debug, Deserialize, JsonSchema, PartialEq)]
enum Queue {
    OnCall,
    Backlog,
}

// Only this test adapter knows the wire format. It always recommends Backlog.
struct AlwaysBacklog;
impl Provider for AlwaysBacklog {
    async fn generate(&self, req: Request, out: &mut Output) -> Result<Metadata, Error> {
        assert!(req.messages.iter().all(|m| !m.content.contains("PRIVATE")));
        out.push(r#"{"decision":{"answer":"Backlog"}}"#).await?;
        Ok(Metadata::default())
    }
}

fn route(incident: Incident) -> Queue {
    match incident.severity {
        Severity::Critical => Queue::OnCall,
        Severity::Minor => Queue::Backlog,
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let agent = Agent::new(Model::from_provider(AlwaysBacklog));
    let triage = Component::pure(route)
        .with_agent(agent)
        .project(|incident| incident.severity)
        .reporting(|incident, queue| {
            !matches!(
                (incident.severity, queue),
                (Severity::Critical, Queue::Backlog)
            )
        });

    for (severity, expected, source) in [
        (Severity::Minor, Queue::Backlog, DecisionSource::Model),
        (Severity::Critical, Queue::OnCall, DecisionSource::Rejected),
    ] {
        let decision = triage
            .run(Incident {
                severity,
                internal_ticket: "PRIVATE-42".into(),
            })
            .await?;
        assert_eq!(decision.value, expected);
        assert_eq!(decision.source, source);
        println!("{:?} via {:?}", decision.value, decision.source);
    }
    Ok(())
}
