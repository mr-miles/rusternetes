#!/usr/bin/env bash
# A/B footprint comparison: run footprint.sh once per variant and print the
# per-phase numbers side by side.
#
#   scripts/bench/compare.sh                       # default: watch history 500 vs 0
#   scripts/bench/compare.sh "base=" "nohist=--watch-history-events 0" "redb=--storage-backend redb"
#
# Each argument is LABEL=EXTRA_ARGS (extra args for the rusternetes binary).
# Extra environment (BINARY, SCENARIOS, DURATION, ...) is passed through; see
# footprint.sh. BINARY may differ per variant by using LABEL=@/path/to/bin:ARGS.
set -euo pipefail
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
OUT=${OUT:-$HERE/../../bench-results}
STAMP=$(date +%Y%m%d-%H%M%S)

variants=("$@")
[ ${#variants[@]} -gt 0 ] || variants=("history500=--watch-history-events 500" "history0=--watch-history-events 0")

labels=()
for v in "${variants[@]}"; do
    label=${v%%=*}; rest=${v#*=}; bin=()
    if [[ $rest == @* ]]; then bin=(--binary "${rest%%:*}"); bin[1]=${bin[1]#@}; rest=${rest#*:}; fi
    "$HERE/footprint.sh" --label "$STAMP-$label" --out "$OUT" --args "$rest" "${bin[@]}"
    labels+=("$label")
done

echo
echo "================ comparison ($STAMP) ================"
printf '%-12s' phase; for l in "${labels[@]}"; do printf '%-34s' "$l  rss_mean/peak MiB  cpu%"; done; echo
phases=$(cut -f1 "$OUT/$STAMP-${labels[0]}/summary.tsv" | tail -n +2)
for p in $phases; do
    printf '%-12s' "$p"
    for l in "${labels[@]}"; do
        awk -F'\t' -v p="$p" '$1==p {printf "%-34s", sprintf("%7.1f / %-7.1f  %6.2f", $4, $5, $9)}' "$OUT/$STAMP-$l/summary.tsv"
    done
    echo
done
echo
for l in "${labels[@]}"; do
    printf '%-12s' "$l"; grep -E '^(binary_bytes|startup_ms|disk_db_kb)=' "$OUT/$STAMP-$l/meta.txt" | tr '\n' ' '; echo
done
