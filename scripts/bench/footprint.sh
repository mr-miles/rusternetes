#!/usr/bin/env bash
# Measure the resource footprint of the all-in-one `rusternetes` binary.
#
# Starts the binary, samples /proc/<pid> once a second (RSS, anonymous RSS,
# peak RSS, threads, open fds, CPU, context switches) and drives a set of
# scenarios through the HTTP API, labelling samples by phase.
#
#   scripts/bench/footprint.sh --label baseline
#   scripts/bench/footprint.sh --label no-history --args "--watch-history-events 0"
#   scripts/bench/footprint.sh --scenarios idle,churn --binary ./target/release/rusternetes
#
# Scenarios: idle | objects | watchers | churn | resume  (comma separated, run in order)
#
# Environment tunables (defaults in brackets):
#   COMPONENTS [api-server,scheduler,controller-manager]  kubelet/kube-proxy need
#              a container runtime / iptables, so they are off by default
#   PORT [16443]  WARMUP [20]s  DURATION [30]s per scenario  SAMPLE_INTERVAL [1]s
#   OBJECTS [500]  OBJECT_BYTES [2048]  WATCHERS [10]  CHURN_RATE [20]/s
#   CURL_ARGS []   extra curl arguments (e.g. "-k -H 'Authorization: Bearer x'")
#   SCHEME [http]  set to https together with --args "--tls" and CURL_ARGS=-k
#
# Output: $OUT/<label>/{summary.tsv,samples.csv,meta.txt,server.log[,resume.txt]}

set -euo pipefail

HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO=$(cd "$HERE/../.." && pwd)
# shellcheck source=lib.sh
. "$HERE/lib.sh"

BINARY=${BINARY:-$REPO/target/release/rusternetes}
LABEL="run-$(date +%Y%m%d-%H%M%S)"
OUT=${OUT:-$REPO/bench-results}
SCENARIOS=${SCENARIOS:-idle,objects,watchers,churn}
BIN_ARGS=""

while [ $# -gt 0 ]; do
    case $1 in
        --binary) BINARY=$2; shift 2 ;;
        --label) LABEL=$2; shift 2 ;;
        --out) OUT=$2; shift 2 ;;
        --scenarios) SCENARIOS=$2; shift 2 ;;
        --args) BIN_ARGS=$2; shift 2 ;;
        -h|--help) sed -n '2,/^set -e/p' "$0" | sed '$d;s/^# \{0,1\}//'; exit 0 ;;
        *) echo "unknown argument: $1" >&2; exit 2 ;;
    esac
done

COMPONENTS=${COMPONENTS:-api-server,scheduler,controller-manager}
PORT=${PORT:-16443}
WARMUP=${WARMUP:-20}
DURATION=${DURATION:-30}
SAMPLE_INTERVAL=${SAMPLE_INTERVAL:-1}
OBJECTS=${OBJECTS:-500}
OBJECT_BYTES=${OBJECT_BYTES:-2048}
WATCHERS=${WATCHERS:-10}
CHURN_RATE=${CHURN_RATE:-20}
CURL_ARGS=${CURL_ARGS:-}
SCHEME=${SCHEME:-http}
API="$SCHEME://127.0.0.1:$PORT"
PAYLOAD=$(payload "$OBJECT_BYTES")
export API CURL_ARGS PAYLOAD DURATION OBJECTS WATCHERS CHURN_RATE

[ -x "$BINARY" ] || { echo "binary not found or not executable: $BINARY (build with: cargo build --release -p rusternetes)" >&2; exit 1; }
[ "$(uname -s)" = Linux ] || { echo "needs Linux /proc" >&2; exit 1; }

RUN_DIR="$OUT/$LABEL"
rm -rf "$RUN_DIR"; mkdir -p "$RUN_DIR/vol"
PHASE_FILE="$RUN_DIR/.phase"; echo startup >"$PHASE_FILE"
export RUN_DIR PHASE_FILE

cleanup() {
    stop_sampler 2>/dev/null || true
    if [ -n "${SERVER_PID:-}" ] && [ -d "/proc/$SERVER_PID" ]; then
        kill "$SERVER_PID" 2>/dev/null || true
        for _ in $(seq 20); do [ -d "/proc/$SERVER_PID" ] || break; sleep 0.5; done
        kill -9 "$SERVER_PID" 2>/dev/null || true
    fi
}
trap cleanup EXIT

# --- start -----------------------------------------------------------------
# shellcheck disable=SC2086
"$BINARY" --bind-address "127.0.0.1:$PORT" --data-dir "$RUN_DIR/data.db" \
    --volume-dir "$RUN_DIR/vol" --components "$COMPONENTS" --disable-dns \
    $BIN_ARGS >"$RUN_DIR/server.log" 2>&1 &
SERVER_PID=$!

START_MS=$(wait_ready 120 "$SERVER_PID") || { echo "server not ready (timeout or exited); see $RUN_DIR/server.log" >&2; tail -20 "$RUN_DIR/server.log" >&2; exit 1; }

{
    echo "label=$LABEL"
    echo "date=$(date -u +%FT%TZ)"
    echo "binary=$BINARY"
    echo "binary_bytes=$(stat -c %s "$BINARY")"
    echo "startup_ms=$START_MS"
    echo "components=$COMPONENTS"
    echo "args=$BIN_ARGS"
    echo "scenarios=$SCENARIOS warmup=$WARMUP duration=$DURATION objects=$OBJECTS object_bytes=$OBJECT_BYTES watchers=$WATCHERS churn_rate=$CHURN_RATE"
    echo "kernel=$(uname -sr) cpus=$(nproc) mem_kb=$(awk '/MemTotal/{print $2}' /proc/meminfo)"
    echo "git=$(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo unknown)$(git -C "$REPO" diff --quiet 2>/dev/null || echo -dirty)"
} >"$RUN_DIR/meta.txt"

start_sampler "$SERVER_PID" "$RUN_DIR/samples.csv" "$SAMPLE_INTERVAL"

# --- phases ----------------------------------------------------------------
phase() { echo "$1" >"$PHASE_FILE"; echo "[$LABEL] phase: $1"; }

phase warmup; sleep "$WARMUP"

IFS=',' read -r -a SCN <<<"$SCENARIOS"
for s in "${SCN[@]}"; do
    declare -F "scn_$s" >/dev/null || { echo "unknown scenario: $s" >&2; exit 2; }
    phase "$s"
    "scn_$s"
done

phase settle; sleep 5   # post-load steady state: does memory come back down?
phase done
sleep "$SAMPLE_INTERVAL"

echo "disk_db_kb=$(du -sk "$RUN_DIR/data.db"* 2>/dev/null | awk '{s+=$1} END{print s+0}')" >>"$RUN_DIR/meta.txt"
stop_sampler
summarize "$RUN_DIR/samples.csv" | grep -v $'^done\t' >"$RUN_DIR/summary.tsv"

echo
echo "== $LABEL  (binary $(( $(stat -c %s "$BINARY") / 1024 / 1024 )) MiB, ready in ${START_MS} ms)"
column -t -s $'\t' "$RUN_DIR/summary.tsv" 2>/dev/null || cat "$RUN_DIR/summary.tsv"
[ -f "$RUN_DIR/resume.txt" ] && { echo; echo "-- resumed-watch status codes"; cat "$RUN_DIR/resume.txt"; }
echo "results: $RUN_DIR"
