# How a hybrid run works

A component exposes a typed input and a typed output. Its implementation can be an ordinary function, an async adapter, a checked model decision or a team. For the same caller contract, each replacement must accept the same inputs, preserve validation and cancellation, and make the same guarantees about side effects. Sharing a signature is only the first test.

## Public package and execution

Import `hybrid::prelude::*` in applications. The public package re-exports the same types that hybrid-runtime implements. The runtime depends on hybrid-core for deterministic transitions. Protocol types remain available without the Tokio driver when default features are disabled. The host, PostgreSQL and offline recording adapters stay separate. No adapter is needed to start a local component.

## Separate proposals from effects

```mermaid
flowchart TD
    A["Typed request"] --> B["Admission and deadline"]
    B --> C["Project visible fields"]
    C --> D["Bounded model turn"]
    D -->|Read| E["Check tool and budget"]
    E -->|Authorized read| D
    D -->|Proposed result| F{"Domain accepts?"}
    D -->|Malformed or unavailable| G["Local rule"]
    F -->|No| G
    G --> H{"Domain accepts?"}
    H -->|No| I["Reject"]
    H -->|Yes| J["Return checked result"]
    F -->|Yes| J
    D -->|Refused or cancelled| K["Stop"]
```

The [advised component](../../sdk/rust/runtime/src/agent/advised.rs) enforces the same predicate on both strategies. Keep the original input in the host. Pass a minimal projection to the model. A tool callback performs only application-authorized reads. A checked proposal can still require consent before delivery.

## Where to extend the framework

| Change | Implement or configure | Invariant to test |
|---|---|---|
| Different model API | [Provider](../../sdk/rust/runtime/src/agent/provider.rs) | One bounded request, streamed previews, explicit completion reason |
| Different business rules | [Component](../../sdk/rust/runtime/src/component.rs) | Typed inputs and outputs, preserved source errors, shared deadline |
| New coordination policy | [Stages and roles](../../sdk/rust/runtime/src/coordination.rs) | Action permissions, visible facts, final answer checks and a finite schedule |
| Different resource lifecycle | [Resource and Startup](../../sdk/rust/host/src/lib.rs) | Acquisition is cancellation-safe and registered resources close in reverse order |
| External effect | [Recipient](../../integrations/rust/src/runtime/mod.rs) | Stable operation identity, atomic receipt, read-only reconciliation |

The [kernel](../../crates/hybrid-core/src/run.rs) accepts explicit events and updates state. The [runtime](../../sdk/rust/runtime/src/lib.rs) supplies deadlines and cancellation. The [host](../../sdk/rust/host/src/process.rs) owns startup and shutdown. Database clients, credentials and access decisions stay at the application boundary.

## Failure rehearsal

Start with [the offline agent](../../sdk/rust/runtime/examples/offline_agent.rs). Then check [a cancelled stream](../../sdk/rust/runtime/tests/provider.rs), [a lost worker response](../../sdk/rust/host/tests/dx.rs) and [concurrent approval and recovery](../../integrations/rust/tests/runtime.rs). A timeout cannot undo a remote commit. Operations in an uncertain state need receipt lookup or operator review.
