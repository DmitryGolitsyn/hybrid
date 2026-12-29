//! Two authorized reads. A structured answer is a proposal, never proof.
mod local;
use hybrid_runtime::prelude::*;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
#[derive(Deserialize, JsonSchema)]
enum Database {
    Orders,
    Catalog,
}
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Query {
    database: Database,
}
#[derive(Serialize, Debug, Deserialize, JsonSchema)]
enum Diagnosis {
    Locks,
    Cpu,
    Unknown,
}
async fn check_locks(q: Query) -> Result<bool, Infallible> {
    println!("check_locks");
    Ok(matches!(q.database, Database::Orders))
}
async fn check_cpu(q: Query) -> Result<bool, Infallible> {
    println!("check_cpu");
    Ok(matches!(q.database, Database::Catalog))
}
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let analyst = Agent::new(local::model()?)
        .policy(Policy::default().tool_calls(1))
        .require_tool()
        .instructions("Choose the relevant tool. If check_locks returns true, answer Locks. If check_cpu returns true, answer Cpu. Otherwise answer Unknown.")
        .tools([tool!(check_locks), tool!(check_cpu)]);
    let proposal = analyst
        .run::<Diagnosis>("Orders database has transactions waiting on locks. Check whether locks are present on Orders.")
        .await?;
    println!("Proposed {proposal:?}");
    Ok(())
}
