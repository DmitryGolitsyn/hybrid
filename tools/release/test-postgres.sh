#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
export HYBRID_PG_STORAGE=tmp
sh tools/release/postgres.sh cargo run --locked --manifest-path integrations/rust/Cargo.toml --example async_preference
sh tools/release/postgres.sh sh -ec '
    cargo test --locked --manifest-path integrations/rust/Cargo.toml --all-features --test runtime -- --ignored --test-threads=1
    cargo test --locked --manifest-path sdk/rust/host/Cargo.toml --all-features --test recovery -- --ignored --test-threads=1
'
sh tools/release/postgres.sh sh -ec '
    psql -X -v ON_ERROR_STOP=1 "$HYBRID_TEST_DSN" -f integrations/rust/sql/journal.sql -f integrations/rust/sql/memory.sql
    cargo test --locked --manifest-path integrations/rust/Cargo.toml --all-features --test contracts -- --ignored --test-threads=1
'
