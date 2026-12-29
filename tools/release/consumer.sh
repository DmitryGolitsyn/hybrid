#!/bin/sh
# Use a clean Cargo client so workspace dev-dependencies cannot mask a missing dependency.
set -eu
cd "$(dirname "$0")/../.."
root=$PWD
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
export CARGO_NET_OFFLINE=true
client=$(mktemp -d)
trap 'rm -rf "$client"' EXIT
cd "$client"
cargo new --edition 2021 --vcs none routing-demo
cd routing-demo
cargo add --path "$root/sdk/rust"
cargo add tokio --features macros,rt
cp "$root/sdk/rust/examples/first.rs" src/main.rs
cargo run --locked

# The same typed provider example must also work through the public package.
cargo add --path "$root/sdk/rust" --features provider
cargo add serde --features derive
cargo add schemars@1
sed 's/^use hybrid_runtime::/use hybrid::/' "$root/sdk/rust/runtime/examples/offline_agent.rs" > src/main.rs
cargo run --locked
