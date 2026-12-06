#!/usr/bin/env bash
# Shared helpers for the footprint benchmark. Sourced by footprint.sh.
# Needs only bash, curl, awk and /proc (Linux). No python.

CLK_TCK=$(getconf CLK_TCK 2>/dev/null || echo 100)

now_ms() { echo $(( $(date +%s%N) / 1000000 )); }

# Value in kB from /proc/<pid>/status for a "Key:   123 kB" line.
status_kb() { awk -v k="$2:" '$1==k {print $2; found=1} END{if(!found) print 0}' "/proc/$1/status"; }

# utime+stime in clock ticks (fields 14 and 15 of /proc/<pid>/stat). The comm
# field can contain spaces, so strip everything up to the last ')' first.
cpu_ticks() {
    local s
    s=$(<"/proc/$1/stat") || return 1
    s=${s##*) }
    # shellcheck disable=SC2086
    set -- $s
    echo $(( ${12} + ${13} ))
}

# One CSV row: ms,phase,rss_kb,anon_kb,hwm_kb,threads,fds,cpu_ticks,vol_ctx,nonvol_ctx
sample_row() {
    local pid=$1 phase=$2 t
    [ -d "/proc/$pid" ] || return 1
    t=$(now_ms)
    echo "$t,$phase,$(status_kb "$pid" VmRSS),$(status_kb "$pid" RssAnon),$(status_kb "$pid" VmHWM),\
$(status_kb "$pid" Threads),$(find "/proc/$pid/fd" -mindepth 1 -maxdepth 1 2>/dev/null | wc -l),\
$(cpu_ticks "$pid"),$(status_kb "$pid" voluntary_ctxt_switches),$(status_kb "$pid" nonvoluntary_ctxt_switches)"
}

# Background sampler. The current phase is read from $PHASE_FILE each tick so
# the driver can switch phases without restarting the sampler.
start_sampler() {
    local pid=$1 out=$2 interval=${3:-1}
    echo "ms,phase,rss_kb,anon_kb,hwm_kb,threads,fds,cpu_ticks,vol_ctx,nonvol_ctx" >"$out"
    (
        while [ -d "/proc/$pid" ]; do
            sample_row "$pid" "$(cat "$PHASE_FILE" 2>/dev/null || echo none)" >>"$out" 2>/dev/null
            sleep "$interval"
        done
    ) &
    SAMPLER_PID=$!
}

stop_sampler() { [ -n "${SAMPLER_PID:-}" ] && kill "$SAMPLER_PID" 2>/dev/null; wait "$SAMPLER_PID" 2>/dev/null || true; }

# Per-phase summary from the sampler CSV, as TSV:
# phase  samples  secs  rss_mean_mb  rss_peak_mb  anon_mean_mb  threads_max  fds_max  cpu_pct  ctx_switch_per_s
summarize() {
    awk -F, -v tck="$CLK_TCK" '
    NR==1 {next}
    {
        p=$2
        if (!(p in n)) { order[++np]=p; first_ms[p]=$1; first_cpu[p]=$8; first_ctx[p]=$9+$10 }
        n[p]++; rss[p]+=$3; anon[p]+=$4
        if ($3>peak[p]) peak[p]=$3
        if ($6>thr[p]) thr[p]=$6
        if ($7>fds[p]) fds[p]=$7
        last_ms[p]=$1; last_cpu[p]=$8; last_ctx[p]=$9+$10
    }
    END {
        print "phase\tsamples\tsecs\trss_mean_mb\trss_peak_mb\tanon_mean_mb\tthreads_max\tfds_max\tcpu_pct\tctx_per_s"
        for (i=1;i<=np;i++) {
            p=order[i]; secs=(last_ms[p]-first_ms[p])/1000
            cpu = secs>0 ? (last_cpu[p]-first_cpu[p])/tck/secs*100 : 0
            ctx = secs>0 ? (last_ctx[p]-first_ctx[p])/secs : 0
            printf "%s\t%d\t%.0f\t%.1f\t%.1f\t%.1f\t%d\t%d\t%.2f\t%.0f\n",
                p, n[p], secs, rss[p]/n[p]/1024, peak[p]/1024, anon[p]/n[p]/1024, thr[p], fds[p], cpu, ctx
        }
    }' "$1"
}

# --- API helpers -----------------------------------------------------------
# API (base URL) and CURL_ARGS (e.g. "-k -H 'Authorization: Bearer ...'") come
# from the driver. Word splitting of CURL_ARGS is intentional.

api() { # api METHOD PATH [curl args...]
    local m=$1 p=$2; shift 2
    # shellcheck disable=SC2086
    curl -s -m 30 -X "$m" $CURL_ARGS "$@" "$API$p"
}

wait_ready() { # wait_ready timeout_s [pid] -> echoes ms to ready; returns 1 on timeout or if pid exits
    local deadline=$(( $(date +%s) + $1 )) t0; t0=$(now_ms)
    while [ "$(date +%s)" -lt "$deadline" ]; do
        [ -z "${2:-}" ] || [ -d "/proc/$2" ] || return 1
        # shellcheck disable=SC2086
        if curl -s -m 2 -o /dev/null -w '%{http_code}' $CURL_ARGS "$API/readyz" 2>/dev/null | grep -q '^200$'; then
            echo $(( $(now_ms) - t0 )); return 0
        fi
        sleep 0.25
    done
    return 1
}

# Extract metadata.resourceVersion of a list response.
list_rv() { api GET "$1?limit=1" | tr -d '\n' | grep -o '"resourceVersion" *: *"[0-9]*"' | head -1 | grep -o '[0-9]*'; }

payload() { printf "%*s" "$1" "" | tr " " x; }

# Write a curl --config file to stdout: one request per object.
# gen_requests METHOD URL_PREFIX COUNT BODY_TEMPLATE(with @N@ and @PAYLOAD@) [content-type] [url-suffix-template]
gen_requests() {
    local method=$1 url=$2 count=$3 tmpl=$4 ctype=${5:-application/json} suffix=${6:-} i body
    for ((i = 0; i < count; i++)); do
        body=${tmpl//@N@/$i}
        body=${body//@PAYLOAD@/$PAYLOAD}
        body=${body//\\/\\\\}; body=${body//\"/\\\"}
        [ "$i" -eq 0 ] || echo next
        printf 'url = "%s%s"\nrequest = "%s"\nheader = "Content-Type: %s"\ndata = "%s"\noutput = "/dev/null"\n' \
            "$url" "${suffix//@N@/$i}" "$method" "$ctype" "$body"
    done
}

kill_all() { [ $# -gt 0 ] || return 0; kill "$@" 2>/dev/null; wait "$@" 2>/dev/null || true; }

# --- scenarios ---------------------------------------------------------------
# Each scenario runs inside the phase the driver set and must be self-contained.

scn_idle() { sleep "$DURATION"; }

# Create OBJECTS ConfigMaps of OBJECT_BYTES each, then idle for DURATION.
scn_objects() {
    api POST /api/v1/namespaces -H 'Content-Type: application/json' \
        -d '{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"bench"}}' >/dev/null
    local cfg="$RUN_DIR/objects.curl"
    gen_requests POST "$API/api/v1/namespaces/bench/configmaps" "$OBJECTS" \
        '{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"cm-@N@"},"data":{"k":"@PAYLOAD@"}}' >"$cfg"
    # shellcheck disable=SC2086
    curl -s -m 600 $CURL_ARGS -K "$cfg" || true
    sleep "$DURATION"
}

# Hold WATCHERS cluster-wide ConfigMap watches open for DURATION.
scn_watchers() {
    local i pids=()
    for ((i = 0; i < WATCHERS; i++)); do
        # shellcheck disable=SC2086
        curl -sN $CURL_ARGS "$API/api/v1/configmaps?watch=true&allowWatchBookmarks=true" -o /dev/null &
        pids+=($!)
    done
    sleep "$DURATION"
    kill_all "${pids[@]}"
}

# WATCHERS open watches while one ConfigMap is patched at CHURN_RATE/s for
# DURATION seconds. This is the path that exercises the watch cache.
scn_churn() {
    api POST /api/v1/namespaces -H 'Content-Type: application/json' \
        -d '{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"bench"}}' >/dev/null
    api POST /api/v1/namespaces/bench/configmaps -H 'Content-Type: application/json' \
        -d "{\"apiVersion\":\"v1\",\"kind\":\"ConfigMap\",\"metadata\":{\"name\":\"churn\"},\"data\":{\"k\":\"$PAYLOAD\"}}" >/dev/null
    local i pids=() total=$(( CHURN_RATE * DURATION )) cfg="$RUN_DIR/churn.curl"
    for ((i = 0; i < WATCHERS; i++)); do
        # shellcheck disable=SC2086
        curl -sN $CURL_ARGS "$API/api/v1/configmaps?watch=true" -o /dev/null &
        pids+=($!)
    done
    gen_requests PATCH "$API/api/v1/namespaces/bench/configmaps/churn" "$total" \
        '{"data":{"n":"@N@","k":"@PAYLOAD@"}}' application/merge-patch+json >"$cfg"
    # shellcheck disable=SC2086
    curl -s -m $(( DURATION + 60 )) $CURL_ARGS --rate "${CHURN_RATE}/s" -K "$cfg" || true
    kill_all "${pids[@]}"
}

# Correctness probe for resumed watches (see docs/BENCHMARKING.md): churn some
# objects, then try to resume from an old and from the current resourceVersion
# and record the HTTP status of each. Writes status lines to $RUN_DIR/resume.txt.
# Expected: 200 for a replayable revision, 410 for a compacted one, never a
# hang or a 5xx.
scn_resume() {
    api POST /api/v1/namespaces -H 'Content-Type: application/json' \
        -d '{"apiVersion":"v1","kind":"Namespace","metadata":{"name":"bench"}}' >/dev/null
    local rv_old rv_new code rv label
    rv_old=$(list_rv /api/v1/configmaps)
    local cfg="$RUN_DIR/resume.curl"
    gen_requests POST "$API/api/v1/namespaces/bench/configmaps" 200 \
        '{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"r-@N@"},"data":{"k":"v"}}' >"$cfg"
    # shellcheck disable=SC2086
    curl -s -m 120 $CURL_ARGS -K "$cfg" || true
    rv_new=$(list_rv /api/v1/configmaps)
    : >"$RUN_DIR/resume.txt"
    for pair in "old:$rv_old" "new:$rv_new" "ancient:1" "future:999999999"; do
        label=${pair%%:*}; rv=${pair#*:}
        # shellcheck disable=SC2086
        code=$(curl -s -m 3 -o /dev/null -w '%{http_code}' $CURL_ARGS \
            "$API/api/v1/configmaps?watch=true&resourceVersion=$rv") || true
        # curl exits 28 on timeout; a 200 watch that streams until -m is healthy.
        echo "$label rv=$rv status=${code:-timeout}" >>"$RUN_DIR/resume.txt"
    done
    sleep "$DURATION"
}
