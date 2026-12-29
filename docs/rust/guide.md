# Your first hybrid component

[Recipes](cookbook.md) · [Architecture](architecture.md)

## 1. Run a rule

Start with [first.rs](../../sdk/rust/examples/first.rs). Change `customers_blocked` to false and the expected value to `Queue::Backlog`. The compiler will reject a handler returning the wrong domain type. Tokio drives the application. Creating a component does not start an executor.

Run the commands below from the root of your checkout. They create a separate example project in the parent directory and use the local source.

```sh
root="$PWD"
cargo new --edition 2021 ../routing-demo
cd ../routing-demo
cargo add --path "$root/sdk/rust"
cargo add tokio --features macros,rt
cp "$root/sdk/rust/examples/first.rs" src/main.rs
cargo run
```

The output is `OnCall`. Your application imports `hybrid::prelude::*`. There is no need to name the execution engine in your manifest. For an existing application, use the same path dependency and the Tokio runtime it already owns. The [runtime README](../../sdk/rust/runtime/README.md) contains a second, tested component.

The advanced examples live in the runtime package. In an application using the main package, replace the `hybrid_runtime::` import prefix with `hybrid::` for components and providers. For the asynchronous coordination API use `hybrid::runtime::coordination`. The path `hybrid::coordination` retains the local coordination protocol.

## 2. Add asynchronous I/O

In [pipeline.rs](../../sdk/rust/runtime/examples/pipeline.rs), reading a report can fail. The next component receives a typed text value only after that read succeeds. The test passes invalid bytes and checks that the original I/O error survives. Use a short `Component::pure` rule for CPU-light transformations and `Component::new` for fallible async functions. Move blocking work off Tokio threads.

## 3. Introduce a model safely

Read [offline_agent.rs](../../sdk/rust/runtime/examples/offline_agent.rs) from the bottom up. The domain owns a routing rule, a projection and a predicate. The agent sees severity only. A model can recommend the backlog. A critical ticket must go to the on-call queue. The test adapter checks that the private ticket did not cross the provider boundary.

Use `with_agent` and finish the component with `reporting` when you need to explain the result. Use `validate` when the caller only needs the checked value. Both paths test the fallback against the same constraint.

| Provider outcome | Component behavior |
|---|---|
| Acceptable typed answer | Return the answer with source Model |
| Rejected or malformed proposal, or unavailable provider | Run the local rule and validate its result |
| Failed local validation | Return Error::Rejected |
| Refusal, cancellation, exhausted budget or tool error | Propagate the error |

To try HTTP, build the [hybrid example](../../sdk/rust/runtime/examples/hybrid.rs) with the `agent` feature. The [example provider](../../sdk/rust/runtime/examples/local/mod.rs) expects a local Chat Completions server on port 18768 by default. Inspect the printed source. A valid local fallback can succeed while the model is offline.

## 4. Carry a request through a service

Use the caller's `Scope` via `within` for related work. Repeated top-level `run` calls start independent deadlines. A timeout ends local waiting. An already committed remote write can still have taken effect.

Follow [web.rs](../../sdk/rust/runtime/examples/web.rs) for Axum. Choose [worker.rs](../../sdk/rust/host/examples/worker.rs) when the process also owns settings, startup, supervision and draining. Before any external write, read the [delivery recipe](cookbook.md#recover-after-losing-a-reply).
