# hybrid-host

**Experimental alpha · Rust 1.85+ · Apache-2.0.** APIs may change before the next release.

Use the host when your service owns process startup and shutdown. Load validated settings once, open resources through `Startup`, and stop intake before releasing shared clients. This example starts a bounded worker, observes a real reply and shuts down without OS signals.

```rust
use hybrid_host::{Host, Result};
use std::num::NonZeroUsize;

enum Product { Keyboard }
#[derive(Debug, PartialEq)]
enum Stock { Available }

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result {
    let stock = Host::using(
        |app| app.respond(NonZeroUsize::MIN, |_: Product| async { Stock::Available }),
        |catalog| async move { Ok(catalog.ask(Product::Keyboard).await?) },
    ).await?;
    assert_eq!(stock, Stock::Available);
    Ok(())
}
```

For long-lived applications, use `Host::new(load).bootstrap(setup).run().await`. See the worker example for readiness, graceful drain and typed configuration. If an accepted request loses its reply, inspect `AskError::delivery` before issuing more work.
