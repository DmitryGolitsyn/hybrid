#!/bin/sh
# Exercise fresh downstream resolution without the framework's lockfile.
set -eu
cd "$(dirname "$0")/../.."
root=$PWD
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
client=$(mktemp -d)
trap 'rm -rf "$client"' EXIT
cd "$client"
mkdir src
cp "$root/sdk/rust/examples/first.rs" src/main.rs
for edition in 2021 2024; do
    for profile in default agent service combined otlp recovery postgres family; do
        echo "Rust 1.85 / edition $edition / $profile"
        rm -f Cargo.lock
        case "$profile" in
            agent|service) features="\"$profile\"" ;;
            combined|family) features='"agent", "service"' ;;
            *) features='' ;;
        esac
        cat >Cargo.toml <<EOF
[package]
name = "hybrid-consumer"
version = "0.0.0"
edition = "$edition"
rust-version = "1.85"
publish = false

[dependencies]
hybrid = { path = "$root/sdk/rust", features = [$features] }
tokio = { version = "1", features = ["macros", "rt"] }
EOF
        case "$profile" in
            otlp|family) echo "hybrid-host = { path = \"$root/sdk/rust/host\", features = [\"otlp\"] }" >>Cargo.toml ;;
            recovery) echo "hybrid-host = { path = \"$root/sdk/rust/host\", default-features = false, features = [\"pooled\"] }" >>Cargo.toml ;;
        esac
        case "$profile" in
            postgres) echo "hybrid-postgres = { path = \"$root/integrations/rust\" }" >>Cargo.toml ;;
            family) cat >>Cargo.toml <<EOF
hybrid-core = { path = "$root/crates/hybrid-core" }
hybrid-runtime = { path = "$root/sdk/rust/runtime", features = ["tracing"] }
hybrid-postgres = { path = "$root/integrations/rust", features = ["billing", "telemetry"] }
hybrid-recording = { path = "$root/sdk/rust/recording" }
EOF
            ;;
        esac
        cargo +1.85.0 check
        if [ "$profile" = default ]; then
            test "$(cargo +1.85.0 run --quiet --locked)" = OnCall
        fi
    done
done
