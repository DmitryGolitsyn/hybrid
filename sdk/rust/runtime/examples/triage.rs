//! Start here. Only the domain vocabulary is required.
use hybrid_runtime::prelude::*;

struct Incident {
    customers_blocked: bool,
}
#[derive(Debug, PartialEq)]
enum Queue {
    OnCall,
    Backlog,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let triage = Component::pure(|incident: Incident| {
        if incident.customers_blocked {
            Queue::OnCall
        } else {
            Queue::Backlog
        }
    });
    let route = triage
        .run(Incident {
            customers_blocked: true,
        })
        .await?;
    assert_eq!(route, Queue::OnCall);
    println!("{route:?}");
    Ok(())
}
