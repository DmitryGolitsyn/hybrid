# Rust recipes

Run commands from the repository root. Start with [the first application](guide.md) if you have not used a component before.

## Pick how work is coordinated

| Scenario | Example or API | Control |
|---|---|---|
| Output type must match the next input | [pipeline](../../sdk/rust/runtime/examples/pipeline.rs) | A compile-fail test protects the type boundary |
| Independent checks and a final verdict | [panel](../../sdk/rust/runtime/examples/panel.rs) | The judge receives votes in registration order. Enable bounded parallelism only for cancellation-safe work |
| React to a typed event | [orders](../../sdk/rust/runtime/examples/orders.rs) | Breadth-first local delivery ends when all branches finish |
| Stop a feedback loop | [limits](../../sdk/rust/runtime/examples/limits.rs) | Count deliveries including fan-out. The example asserts a limit error and cancellation |
| Choose the next authorized read dynamically | [Role, Stage and Plan](../../sdk/rust/runtime/src/coordination.rs) | Restrict visible facts and proposed reads independently. Bound the schedule and check the verdict |
| Give the model read tools | [diagnostic](../../sdk/rust/runtime/examples/diagnostic.rs) | Check typed arguments, allowlisted tools and the final answer. A successful read alone proves no conclusion |

```sh
cargo run --locked --manifest-path sdk/rust/runtime/Cargo.toml --example panel
cargo run --locked --manifest-path sdk/rust/runtime/Cargo.toml --example orders
cargo run --locked --manifest-path sdk/rust/runtime/Cargo.toml --example limits
```

Expect `Hold`, then `Shipment planned for order 42`. The limits example exits silently on success. Local choreography has no persistence across process restarts.

## Serve requests and drain workers

```sh
cargo run --locked --manifest-path sdk/rust/runtime/Cargo.toml --features service --example web
```

In another terminal run `curl -fsS http://127.0.0.1:8080/stock/keyboard`. Expect `Available`. Try `/readyz` and `/metrics`, then stop with Ctrl+C. For server-sent events see [stream.rs](../../sdk/rust/runtime/examples/stream.rs). Treat deltas as previews. Check the completion reason before consuming the final result.

For a separate worker, run `cargo run --locked --manifest-path sdk/rust/host/Cargo.toml --example worker`. Management probes use port 9080. Set ROLLUP_CAPACITY to 0 to see startup fail. Clear the override and restart. Register resources before the next await, signal readiness after initialization, stop intake on shutdown, finish accepted jobs and close resources in reverse order.

## Recover after losing a reply

For [local requests](../../sdk/rust/host/src/request.rs), inspect `AskError::delivery`. NotSubmitted means the queue never accepted the request. OutcomeUnknown requires reconciliation. HandlerFailed preserves the application error. None of these states automatically retries.

Try the [reconnect example](../../integrations/rust/examples/async_preference.rs) using the command in the [PostgreSQL adapter guide](../../integrations/rust/README.md#reconnect-and-resume). Install the schema with a migration role, then bind an authenticated owner per request. Never hold a connection while waiting for a human.

1. Propose a typed command with a stable operation ID, expected version and expiry. Use `propose_after` for durable ordering.
2. Show that exact command to the reviewer. After explicit consent call `approve`. A mismatch requires fresh inspection.
3. Resume a ready operation. Only Applied confirms the effect. A conflict requires a new domain decision.
4. After a timeout, inspect the original ID. An uncertain send is resolved by looking up its receipt. A new ID could duplicate the effect.
5. Escalate unresolved cases to the authorized reviewer. Preserve the receipt and audit evidence.

For a reusable checkpoint instead of the preference example see [recovery.rs](../../sdk/rust/host/src/recovery.rs). Set an immutable step ID and bind the full input, model and policy version to it. Reconcile uncertain work before acknowledging a redelivery.
