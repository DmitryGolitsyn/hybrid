# Hybrid

**Experimental alpha · Rust 1.85+ · Apache-2.0.** APIs may change before the next release. Pin `hybrid = "=0.1.0-alpha.1"` when using the published package. For this example add Tokio 1 with the `macros` and `rt` features.

**Models propose. Your code decides.**

Build async Rust applications from typed functions, events and bounded AI agents. Start with one import. Add a model only at the decision that needs it.

```rust
use hybrid::prelude::*;

struct Incident { customers_blocked: bool }

#[derive(Debug, PartialEq)]
enum Queue { OnCall, Backlog }

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let triage = Component::pure(|incident: Incident| {
        if incident.customers_blocked { Queue::OnCall } else { Queue::Backlog }
    });
    let route = triage.run(Incident { customers_blocked: true }).await?;
    assert_eq!(route, Queue::OnCall);
    Ok(())
}
```

Use `Component::new` for fallible async functions. Compose with `then`, run independent members with `Team`, or dispatch events with `App`. Reuse the caller's `Scope` to propagate cancellation and deadlines. The application owns the Tokio executor.

## Features

| Need | Enable |
|---|---|
| Components, workflows and events | Default features |
| A custom model provider and tools | `provider` |
| The HTTP chat client | `chat` |
| Integrated agent with streaming | `agent` |
| Axum service with telemetry | `service` |
| Individual integrations | `http`, `tracing`, `telemetry` |
| Protocol types and local state machines without Tokio | `default-features = false` |

For lower-level controls use `hybrid::Runtime` and `hybrid::runtime::coordination`. The original local protocol is available as `hybrid::Run` and `hybrid::coordination`. Add hybrid-host for supervised services, hybrid-postgres for durable receipts, or hybrid-recording for offline replay. These adapters are independent dependencies.
