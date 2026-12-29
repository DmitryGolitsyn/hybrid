# hybrid-runtime

**Experimental alpha · Rust 1.85+ · Apache-2.0.** APIs may change before the next release.

Start with `hybrid::prelude::*` in applications. Use this crate directly for execution infrastructure inside an existing Tokio application. A component maps one domain type to another. A policy bounds admission and duration. Use `within` to propagate a caller's scope instead of starting another deadline.

```rust
use hybrid_runtime::prelude::*;

struct Invoice { lines: Vec<u32> }
#[derive(Debug, PartialEq)]
struct Total(u64);

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let total = Component::pure(|invoice: Invoice| {
        Total(invoice.lines.into_iter().map(u64::from).sum())
    });
    let amount = total.run(Invoice { lines: vec![20, 22] }).await?;
    assert_eq!(amount, Total(42));
    Ok(())
}
```

For asynchronous I/O, wrap a fallible async function with `Component::new`. Compose with `then`, combine independent members with `Team`, or dispatch local events with `App`. Run the following in this crate's directory.

```sh
cargo run --locked --example triage
cargo run --locked --features provider --example offline_agent
```

The second example injects a test provider. It shows a model decision and a rejected suggestion that falls back to local rules. Use the `agent` feature for the HTTP provider. A proposed write still requires separate authorization and durable delivery.
