//! Only a minimal projection is exposed. Verify both strategies against the original input.
mod local;
use hybrid_runtime::prelude::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
#[derive(Clone, Serialize)]
struct Incident {
    blocked: bool,
    internal_ticket: u64,
}
#[derive(Deserialize, JsonSchema, Debug, PartialEq)]
enum Diagnosis {
    Locks,
    Clear,
}
fn rules(i: Incident) -> Diagnosis {
    if i.blocked {
        Diagnosis::Locks
    } else {
        Diagnosis::Clear
    }
}
fn supported(i: &Incident, d: &Diagnosis) -> bool {
    matches!(
        (i.blocked, d),
        (true, Diagnosis::Locks) | (false, Diagnosis::Clear)
    )
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let analyst = Agent::new(local::model()?).instructions("True means Locks. False means Clear.");
    let diagnostics = Component::pure(rules)
        .with_agent(analyst)
        .project(|i| i.blocked)
        .reporting(supported);
    let result = diagnostics
        .run(Incident {
            blocked: true,
            internal_ticket: 99,
        })
        .await?;
    assert_eq!(result.value, Diagnosis::Locks);
    println!("{:?} via {:?}", result.value, result.source);
    Ok(())
}
