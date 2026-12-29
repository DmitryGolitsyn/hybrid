# Contributing to the Rust preview

The six Rust crates use Apache-2.0. Submit only code you have permission to contribute under this license. Work on one observable behavior at a time. Include the failing case, the typed API a caller uses, the relevant invariant and the tests you ran.

## Scope of a contribution

Describe the origin of any code, SQL, fixtures or examples that you did not write. List required notices and preserve attribution. Confirm in the pull request that you have permission to contribute the material under Apache-2.0. Use synthetic data for reproductions. Follow the [security policy](SECURITY.md) for private reports.

## Local checks

Use a current stable Rust toolchain with rustfmt and Clippy, Python 3.12 or later and Rust 1.85.0 for compatibility checks. From the repository root run the documentation checks, then tests and lints for each affected package. The example below covers the host.

```sh
sh tools/release/docs.sh
cargo test --locked --all-features --manifest-path sdk/rust/host/Cargo.toml
cargo clippy --locked --all-targets --all-features --manifest-path sdk/rust/host/Cargo.toml -- -D warnings
```

In the six-crate Rust workspace, run `python3 -B tools/release/features.py` to check the library and all targets with each Cargo feature independently. Run `sh tools/release/msrv.sh` to exercise new consumer projects on Rust 1.85.0.

New public items need meaningful rustdoc. Include fallibility, ownership, cancellation and retry behavior where relevant. README Rust snippets in each package run as doctests. Update the [cookbook](docs/rust/cookbook.md) and [change log](CHANGELOG.md) for changes callers need to understand.

## Disposable PostgreSQL tests

Put PostgreSQL 16 or 17 client and server binaries on PATH. Use a regular OS account. The script starts its own loopback cluster with a temporary password, cleans it up on exit and requires no production DSN. It tests recovery, duplicate delivery, ordering and concurrency. The default temporary directory is required for the host recovery fixture.

```sh
sh tools/release/test-postgres.sh
```

## Review checklist

- Check the default build and the relevant Cargo features. Avoid new dependencies for users who leave the feature off.
- Demonstrate that invalid inputs, cancellations and duplicate requests preserve the documented behavior.
- Keep code and tests independent of working-directory secrets, paid models and external services by default.
- Identify any change to stored data, the protocol, the minimum Rust version or the public interface. Include migration instructions for incompatible changes.

## Release process

Maintainers can use the [publishing guide](docs/rust/releasing.md) to check a candidate and request a release.
