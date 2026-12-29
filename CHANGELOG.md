# Rust change log

## [0.1.0-alpha.1](https://github.com/DmitryGolitsyn/hybrid/releases/tag/v0.1.0-alpha.1) · 2026-12-29 (UTC)

First experimental Rust release under Apache-2.0. APIs, feature flags and stored data formats may change. Pin this exact version when evaluating it. Use a disposable database for trials.

- Made `hybrid` the application entry point. Use `hybrid::prelude::*`. The package enables Tokio support by default. Existing protocol clients can set `default-features = false` for the protocol profile without third-party dependencies. Direct `hybrid-runtime` imports still work with its defaults.
- Preserved the local `hybrid::coordination` API. Async coordination is available under `hybrid::runtime::coordination`. Host, PostgreSQL and recording remain separate.
- Aligned the six Rust libraries and pinned internal prerelease dependencies. Existing path imports continue to work.
- Added a model-free agent walkthrough with a deterministic test provider, typed output validation and fallback.
- Included SQL and test fixtures inside their respective packages. Repository benchmark harnesses stay outside package archives.
- Documented public items and added doctests, archive validation and documentation checks.
- Fixed a shutdown race in Host::using. Dropping the last local queue sender after a successful client call could report a critical worker failure.
- Constrained transitive dependencies for Rust 1.85 applications on Editions 2021 and 2024.
- Combined receipt reservation and the version-checked preference update for existing rows. Added tests for duplicate delivery, contention and revocation during lock waits.
- Added a runnable asynchronous PostgreSQL example that verifies one durable receipt after reconnect and repeated delivery.
- Verified recording and replay produce the same result. Added isolated Cargo feature checks to CI.

### Known limitations

The PostgreSQL workload has exceeded the p99 target of 50 ms and maximum queue delay of 250 ms. Production qualification remains open. See the [delivery recipe](docs/rust/cookbook.md#recover-after-losing-a-reply) before handling external effects.
