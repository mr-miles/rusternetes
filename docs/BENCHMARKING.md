# Footprint benchmarking

`scripts/bench/` measures the resource footprint of the all-in-one `rusternetes`
binary so changes aimed at a smaller footprint (single-node dev/test use) can be
judged on numbers rather than guesses.

Requirements: Linux (reads `/proc`), bash, curl >= 7.84, awk. No other tooling.

```bash
cargo build --release -p rusternetes            # default features: sqlite
scripts/bench/footprint.sh --label baseline      # one run
scripts/bench/compare.sh                         # A/B: watch history 500 vs 0
scripts/bench/compare.sh "sqlite=" "redb=--storage-backend redb"   # needs --features redb build
```

Results are written to `bench-results/<label>/` (git-ignored):

| File | Contents |
|---|---|
| `summary.tsv` | per-phase mean/peak RSS, anon RSS, max threads and fds, CPU %, context switches/s |
| `samples.csv` | raw once-per-second samples (RSS, anon, peak RSS, threads, fds, CPU ticks, ctx switches) |
| `meta.txt` | binary size, time to `/readyz`, DB size on disk, host, args, git revision |
| `server.log` | the server's output |
| `resume.txt` | status codes from the `resume` scenario |

## Scenarios

Run in order, each in its own labelled phase, after a `WARMUP` period. A final
`settle` phase shows whether memory returns after load.

| Scenario | What it does | What it shows |
|---|---|---|
| `idle` | nothing for `DURATION` s | steady-state CPU/RSS: controller resyncs, heartbeats, timers |
| `objects` | creates `OBJECTS` ConfigMaps of `OBJECT_BYTES` each, then idles | memory per stored object, list/decode cost, DB growth |
| `watchers` | holds `WATCHERS` cluster-wide ConfigMap watches open | per-watch overhead |
| `churn` | `WATCHERS` open watches + one ConfigMap patched at `CHURN_RATE`/s | watch fan-out and the watch-cache history cost |
| `resume` | resumes watches from an old, current, ancient and future `resourceVersion` | correctness probe, see below |

### The `resume` probe

It records the HTTP status of watches resumed at known revisions in
`resume.txt`. Healthy output has no hang and no 5xx:

- `200` for a revision the store can replay,
- `410 Gone` for a compacted/too-old revision (clients then relist),
- `429` + `Retry-After` only for a revision *ahead* of the store.

Use it to check that changing watch-history retention does not change
resumed-watch behaviour.

## Tunables

Environment variables (see the header of `footprint.sh`): `COMPONENTS`
(default `api-server,scheduler,controller-manager`; the kubelet and kube-proxy
need a container runtime and iptables, so add them only where available),
`PORT`, `WARMUP`, `DURATION`, `SAMPLE_INTERVAL`, `OBJECTS`, `OBJECT_BYTES`,
`WATCHERS`, `CHURN_RATE`, `SCENARIOS`, `BINARY`, `CURL_ARGS`, `SCHEME`.
Extra binary flags go through `--args "..."`.

## Reading the numbers

- Prefer **`anon_mean_mb`** and **`rss_peak_mb`** over mean RSS: RSS includes
  file-backed pages (the binary, the mmap'd redb file) that the kernel can drop.
- CPU % is total process CPU over the phase divided by wall time, so 100 is one
  full core.
- Compare runs on the same machine, from a quiet system, and repeat them: a
  single run on a shared host is noisy. Keep `DURATION` >= 30 s for CPU numbers.
- The harness measures only the server process. It does not count the container
  runtime or the workloads the kubelet starts.
- Debug builds are not representative; use `--release`.
