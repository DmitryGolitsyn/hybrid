# Working on the Rust framework

Start at [the guide](docs/rust/guide.md) and [architecture](docs/rust/architecture.md). Use the nearest compiling example as the source for API syntax. The current focus is Rust. Start application examples with `use hybrid::prelude::*;`. Use hybrid-runtime directly only for engine-level examples. Keep hybrid-core independent of clocks, I/O and Tokio.

- Use Tokio futures for application I/O. Pass an existing Scope through nested calls. Keep domain types at public boundaries.
- Keep the kernel deterministic. Keep model access behind Provider. Project only approved fields and validate local and model results against the same predicate.
- Bound event deliveries, model turns and tool calls. Do not retry an uncertain effect under a fresh ID. Preserve consent, revocation, per-owner isolation and atomic receipts.
- Document changed public APIs in rustdoc. Cover success, cancellation, failure and retry semantics. Update an executable example or test when behavior changes.
- Run `sh tools/release/docs.sh` and the affected crate's tests using `cargo test --locked --all-features --manifest-path path/to/Cargo.toml`. Use [the database recipe](CONTRIBUTING.md) for ignored tests on a disposable cluster.
- Keep production acceptance separate from unit tests. Record skipped checks and actual measurements. Keep credentials, raw prompts and customer data out of examples, logs and fixtures.

All six Rust crates use Apache-2.0. Keep publication disabled during preparation. Public distribution requires explicit approval. See [the security policy](SECURITY.md) for private reporting.
