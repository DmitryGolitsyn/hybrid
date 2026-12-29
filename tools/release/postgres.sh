#!/bin/sh
# Disposable, local-only cluster. Never connects to an application's database.
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
cd "$root"
# The volume mode uses the checkout filesystem for both the data directory and WAL.
case "${HYBRID_PG_STORAGE:-tmp}" in
    tmp) parent=/tmp ;;
    volume) parent=$root/target; mkdir -p "$parent" ;;
    *) echo "expected HYBRID_PG_STORAGE=tmp or volume" >&2; exit 1 ;;
esac
lab=$(mktemp -d "$parent/hybrid-pg.XXXXXXXX")
trap 'pg_ctl -D "$lab/db" -m fast -w stop >/dev/null 2>&1 || true; rm -rf "$lab"' EXIT
trap 'exit 1' INT TERM
umask 077
port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])')
PGPASSWORD=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
export PGPASSWORD
printf '%s\n' "$PGPASSWORD" > "$lab/pw"
initdb -U hybrid_lab -D "$lab/db" --pwfile="$lab/pw" --auth-local=reject --auth-host=scram-sha-256 --no-locale -E UTF8 >/dev/null
cat >> "$lab/db/postgresql.conf" <<END
listen_addresses = '127.0.0.1'
port = $port
unix_socket_directories = ''
fsync = on
synchronous_commit = on
full_page_writes = on
track_wal_io_timing = on
END
if [ "${HYBRID_PROFILE_PG:-}" = 1 ]; then
    cat >> "$lab/db/postgresql.conf" <<END
shared_preload_libraries = 'pg_stat_statements'
track_io_timing = on
log_lock_waits = on
deadlock_timeout = '10ms'
END
fi
export HYBRID_LAB="$lab" HYBRID_TEST_DSN="host=127.0.0.1 port=$port user=hybrid_lab dbname=postgres sslmode=disable connect_timeout=3"
pg_ctl -D "$lab/db" -l "$lab/server.log" -w start >/dev/null || { cat "$lab/server.log" >&2; exit 1; }
"$@"
