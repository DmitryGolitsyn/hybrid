# Hybrid

**Models propose. Your code decides.**

Build a Tokio application that combines ordinary Rust rules with bounded model proposals. Your domain code decides what counts as an acceptable answer. Use the same component in a worker, an HTTP handler or a local test.

**Experimental · 0.1.0-alpha.1 · Rust 1.85+ · Apache-2.0.** Use this alpha for evaluation. APIs and storage formats may change between prereleases. The PostgreSQL adapter has yet to demonstrate sustained p99 latency within 50 ms and queue delay within 250 ms. Keep production traffic on a qualified system.

[First application](docs/rust/guide.md) · [Recipes](docs/rust/cookbook.md) · [Architecture](docs/rust/architecture.md) · [API reference](https://docs.rs/hybrid/0.1.0-alpha.1/hybrid/) · [Release notes](https://github.com/DmitryGolitsyn/hybrid/releases/tag/v0.1.0-alpha.1) · [Changes](CHANGELOG.md) · [Contributing](CONTRIBUTING.md) · [Reporting problems](SECURITY.md)

## Two commands from a checkout

Install current stable Rust with Cargo. The first build fetches dependencies. Neither example requires a model server, an API key or a database.

```sh
cargo run --locked -p hybrid --example first
cargo run --locked --manifest-path sdk/rust/runtime/Cargo.toml --features provider --example offline_agent
```

The [first example](sdk/rust/examples/first.rs) prints `OnCall`. The [second](sdk/rust/runtime/examples/offline_agent.rs) injects a provider that always recommends the backlog. Its two output lines show when the domain accepts that recommendation and when the local rule takes over.

```text
Backlog via Model
OnCall via Rejected
```

Try changing the critical incident to a minor one. The second assertion now fails because the domain allows the provider's recommendation.

## Use Hybrid in an application

Follow the [checkout instructions](docs/rust/guide.md) to try the code locally. To install from [crates.io](https://crates.io/crates/hybrid/0.1.0-alpha.1), pin the exact prerelease in your application and keep Cargo.lock under version control.

```toml
[dependencies]
hybrid = "=0.1.0-alpha.1"
tokio = { version = "1", features = ["macros", "rt"] }
```

Copy [first.rs](sdk/rust/examples/first.rs) into `src/main.rs` and run `cargo run`. The built-in example uses a current-thread runtime. An existing service can reuse its own Tokio runtime.

## Choose a starting point

| Need | Package | Start here |
|---|---|---|
| A typed async function, workflow, team or agent | [hybrid](sdk/rust/README.md) | [First component](sdk/rust/examples/first.rs) |
| Config, workers, probes and shutdown | [hybrid-host](sdk/rust/host/README.md) | [Worker](sdk/rust/host/examples/worker.rs) |
| Durable consent and receipts | [hybrid-postgres](integrations/rust/README.md) | [Reconnect and resume](integrations/rust/examples/async_preference.rs) |
| Executor integration and cancellation | [hybrid-runtime](sdk/rust/runtime/README.md) | [Scopes](sdk/rust/runtime/src/lib.rs) |
| State transitions and accounting | [hybrid-core](crates/hybrid-core/README.md) | [State machine](crates/hybrid-core/src/run.rs) |
| Offline replay | [hybrid-recording](sdk/rust/recording/README.md) | [Recording adapter](sdk/rust/recording/src/lib.rs) |

Start with `use hybrid::prelude::*;`. The main package brings in the runtime and deterministic kernel. Add the `provider` feature for custom models, `agent` for the integrated client, or `service` for HTTP and telemetry. For rustdoc with optional APIs visible, run `cargo doc -p hybrid --locked --all-features --no-deps --open`.

## License and support

The six Rust crates are distributed under Apache-2.0 with the accompanying NOTICE. Each crate includes both files. See [Contributing](CONTRIBUTING.md) for the local test commands and [Security](SECURITY.md) for private reports and support during the alpha series.
