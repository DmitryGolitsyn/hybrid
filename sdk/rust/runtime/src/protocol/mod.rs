//! Typed execution protocol shared by the façade and Tokio driver.
//! These contracts require neither a Tokio executor nor a network client.
pub mod coordination;
pub mod model;
mod run;

pub use hybrid_core::protocol::{
    Event, Intent, Limits, Outcome, Proposal, Receipt, Rejection, RunError, Stop,
};
pub use run::{MessageId, Revision, Run};
