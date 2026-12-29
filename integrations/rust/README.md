# hybrid-postgres

**Experimental alpha · Rust 1.85+ · Apache-2.0.** APIs may change before the next release. Use a disposable database. Sustained latency and queue targets remain unverified.

Use the default `pool` feature for Tokio services. Run migrations once under a separate role. Bind authenticated ownership per request with `MemoryPool::bind`. The host must obtain consent for the exact command and keep its ID across timeouts.

```rust
#[cfg(feature = "pool")]
use hybrid_postgres::{
    memory::Preference, runtime::{Preferences, Scope}, Command, Phase, Result,
};

#[cfg(feature = "pool")]
async fn confirm(
    preferences: &Preferences,
    scope: &Scope,
    approved: &Command<Preference>,
) -> Result<Phase> {
    // The host has already obtained consent for the exact command.
    let phase = preferences.approve(scope, approved).await?;
    if phase == Phase::Ready {
        return preferences.resume(scope, &approved.id).await;
    }
    Ok(phase)
}
```

Only `Applied` confirms the change. Inspect other outcomes. When delivery is uncertain, reconcile against a receipt using the original ID. The optional `blocking` feature supports legacy tools and must stay off Tokio worker threads.

## Reconnect and resume

From the repository root, use a regular OS account with PostgreSQL 16 or 17 server tools on PATH.

```sh
sh tools/release/postgres.sh cargo run --locked -p hybrid-postgres --example async_preference
```

This starts a disposable loopback database, records approval, reconnects and resumes the same operation twice. It checks the stored version and the number of receipts, then prints `Preference applied once after reconnect`. The script stops the server and removes its temporary data. In an application, obtain approval separately and use an authenticated owner for each request.

With default features disabled the crate exposes data types. Enable `runtime` for Tokio, `pool` for pooled execution, or `blocking` for synchronous migration tools.
