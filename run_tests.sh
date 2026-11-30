#!/usr/bin/env bash
# run_tests.sh - build, install and test pg_scheduler against a local cluster
#
# Creates a throwaway cluster (if needed), installs the extension, starts the
# server, runs `make installcheck` (regression + TAP tests) and stops the
# server again.  Every setting can be overridden through the environment:
#
#   PG_CONFIG  pg_config of the target installation (default: from $PATH)
#   PGDATA     data directory of the test cluster   (default: ./tmp_cluster)
#   PGPORT     port of the test cluster              (default: 5433)
#   JOBS       parallel make jobs                    (default: 4)
#   SUDO       command prefix for `make install`; set SUDO= when the
#              installation directory is writable    (default: sudo)
#
# On failure, see regression.diffs and tmp_check/log/.

set -euo pipefail

PG_CONFIG="${PG_CONFIG:-$(command -v pg_config || true)}"
if [ -z "$PG_CONFIG" ]; then
    echo "pg_config not found: add it to PATH or set PG_CONFIG" >&2
    exit 1
fi

# Change to the script's directory (the extension root)
cd "$(dirname "$0")"

BINDIR="$("$PG_CONFIG" --bindir)"
PGCTL="${PGCTL:-$BINDIR/pg_ctl}"
INITDB="$BINDIR/initdb"
PGDATA="${PGDATA:-$PWD/tmp_cluster}"
PGPORT="${PGPORT:-5433}"
JOBS="${JOBS:-4}"
SUDO="${SUDO-sudo}"

# Stop the server on exit.  Build and test output is left in place so that
# failures can be inspected.
cleanup() {
    echo ">>> Stopping PostgreSQL server..."
    "$PGCTL" stop -D "$PGDATA" -m fast >/dev/null 2>&1 || true
}

# Trap EXIT to ensure cleanup is called on normal or abnormal exit
trap cleanup EXIT

# 0. Create a test cluster if it does not exist yet
if [ ! -d "$PGDATA" ]; then
    echo ">>> Creating test cluster in $PGDATA"
    "$INITDB" -D "$PGDATA" -U postgres --auth=trust >/dev/null
    cat >> "$PGDATA/postgresql.conf" <<EOF
port = $PGPORT
shared_preload_libraries = 'scheduler'
scheduler.database = 'postgres'
scheduler.wake_interval = '1s'
EOF
fi

# 1. Clean
echo ">>> Cleaning previous build"
make USE_PGXS=1 PG_CONFIG="$PG_CONFIG" clean

# 2. Build
echo ">>> Building with -j$JOBS"
make USE_PGXS=1 PG_CONFIG="$PG_CONFIG" -j"$JOBS"

# 3. Install into the target PostgreSQL
echo ">>> Installing extension"
${SUDO:+$SUDO }make USE_PGXS=1 PG_CONFIG="$PG_CONFIG" install

# 4. Start the server (ignore errors if already running)
echo ">>> Starting PostgreSQL server"
"$PGCTL" start -D "$PGDATA" -l "$PGDATA/server.log" -w || {
    echo ">>> Failed to start server, maybe it's already running. Checking status..."
    "$PGCTL" status -D "$PGDATA"
}

# Determine which role to connect as (the cluster may have been created by the
# OS user or by "postgres"; do not assume either).
export PGHOST="${PGHOST:-localhost}"
PGUSER="${PGUSER:-}"
export PGPORT
if [ -z "$PGUSER" ]; then
    for candidate in "$(id -un)" postgres; do
        if "$BINDIR/psql" -h "$PGHOST" -p "$PGPORT" -U "$candidate" -d postgres \
             -tAc 'SELECT 1' >/dev/null 2>&1; then
            PGUSER="$candidate"
            break
        fi
    done
fi
export PGUSER

# 5. Run regression tests (including TAP if enabled)
echo ">>> Running tests (make installcheck)"
echo ">>> Connecting as role '${PGUSER:-<default>}'"
# We don't want set -e to abort on test failure, so we handle the exit code manually
set +e
make USE_PGXS=1 PG_CONFIG="$PG_CONFIG" installcheck
TEST_RESULT=$?
set -e

if [ $TEST_RESULT -ne 0 ]; then
    echo ">>> WARNING: tests failed with exit code $TEST_RESULT"
    # Server will still be stopped via trap cleanup
else
    echo ">>> All tests passed successfully"
fi

# Server will be stopped automatically on script exit (trap cleanup)

exit $TEST_RESULT
