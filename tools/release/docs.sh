#!/bin/sh
# The same commands work in the private tree and in the Rust-only checkout.
set -eu
cd "$(dirname "$0")/../.."
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}"
export RUSTDOCFLAGS="${RUSTDOCFLAGS:-} -D warnings -D missing-docs -D rustdoc::broken_intra_doc_links"
for dir in crates/hybrid-core sdk/rust sdk/rust/runtime sdk/rust/host integrations/rust sdk/rust/recording; do
    echo "Checking $dir"
    manifest=$dir/Cargo.toml
    cargo fmt --manifest-path "$manifest" --check
    cargo doc --locked --lib --no-deps --all-features --manifest-path "$manifest"
    cargo test --locked --all-features --doc --manifest-path "$manifest"
    cargo check --locked --all-features --all-targets --manifest-path "$manifest"
done
runtime=sdk/rust/runtime/Cargo.toml
for example in triage pipeline orders limits panel; do
    cargo run --quiet --locked --manifest-path "$runtime" --example "$example"
done
cargo run --quiet --locked --manifest-path "$runtime" --features provider --example offline_agent
cargo check --locked -p hybrid --no-default-features --lib
cargo check --locked -p hybrid --no-default-features --features agent --lib
sh tools/release/consumer.sh
# Проверяем запись и воспроизведение без модели и обращения к сети.
record=$(mktemp -d)
trap 'rm -rf "$record"' EXIT
transfer() {
    cargo run --quiet --locked --manifest-path sdk/rust/recording/Cargo.toml --example transfer -- sql "$1" "$record/trace.json"
}
observed=$(transfer record)
replayed=$(transfer replay)
test -n "$observed"
test "$observed" = "$replayed"
printf 'Recording and replay match (%s)\n' "$observed"
