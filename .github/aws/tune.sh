#!/usr/bin/env bash
# bootstrap/spate-glibc-cause only, not for merge: why spate #2083 halved the
# arm's throughput under glibc. Nothing this box measures is published.
#
# Legs, all on the spate 0.5.0 arm:
#   good          the commit before #2083: old map, one small allocation per
#                 new dictionary value
#   bad           #2083: new table, no allocation per value
#   table-allocs  #2083 with the per-value allocations put back
#   map-inline    the old map with its keys held inline, so no allocations
#   bad-notcache  the bad image with glibc's per-thread cache turned off
# The theory under test: the thread cache hands a pipeline thread a chunk that
# belongs to another thread's arena, and the event Vec then grows in that arena
# under its lock. A laptop probe shows that state; this box shows whether it is
# what costs the throughput.
#
# Timed cells come first, interleaved. The probe cells follow, one for each
# build, and count the pipeline threads in that state. The probe is preloaded
# there, so their rates are not compared with anything.
set -euo pipefail

: "${REPO:?}" "${ENV_ID:?}" "${S3_RUN:?}" "${TTL_HOURS:?}"
cd "$REPO"
. "$REPO/.github/aws/tune-lib.sh"
trap ship EXIT
mkdir -p "$DIAG/arena"
SAMPLE_CALLERS=queued_spin_lock_slowpath

install_perf
ARM=/opt/arm-v050
harness_at "$ARM" 261ed03
export SPATE_GIT=/opt/spate
git clone -q https://github.com/spate-etl/spate "$SPATE_GIT"
build() { # tag rev [patch]
  bash "$REPO/.github/aws/build-from.sh" "$ARM" "$@" >>"$LOG" 2>&1
  note "$(grep '^image ' "$LOG" | tail -1)"
}
build good eab27f9b8f0feade3825c0ae1ace537ed976beed
build bad fb06783daa363a8a321752946f0d3af20865d751
build table-allocs fb06783daa363a8a321752946f0d3af20865d751 "$REPO/.github/aws/glibc-cause/table-with-allocs.patch"
build map-inline eab27f9b8f0feade3825c0ae1ace537ed976beed "$REPO/.github/aws/glibc-cause/map-without-allocs.patch"

note "prefilling the run-mode corpus"
"$BENCH" prefill --env "$ENV_ID" >>"$LOG" 2>&1

leg() { # label leg
  entrant_reset
  case $2 in
    bad-notcache) use_image bad; entrant_env GLIBC_TUNABLES glibc.malloc.tcache_count=0 ;;
    *) use_image "$2" ;;
  esac
  cell "$1" spate:native --reps 1
  entrant_reset
}
leg good-1 good
leg bad-1 bad
leg bad-notcache-1 bad-notcache
leg bad-notcache-2 bad-notcache
leg bad-2 bad
leg good-2 good

# The harness removes the arm's container after a drain, so its log is followed
# while it runs.
arena_log() { # tag
  local c seen=""
  while :; do
    c=$(docker ps -q --no-trunc -f name=spate-bench-sut-sut)
    # Once for each container: a second read would repeat its whole log.
    if [ -n "$c" ] && [ "$c" != "$seen" ]; then
      seen=$c
      docker logs -f "$c" 2>&1 | grep --line-buffered -E '^(ARENA|SEED|FLIP)' >"$DIAG/arena/$1.${c:0:12}.txt" || true
    fi
    sleep 1
  done
}
for t in good bad table-allocs map-inline; do
  use_image "$t-probe"
  arena_log "$t" & ap=$!
  cell "probe-$t" spate:native --reps 1
  kill "$ap" 2>/dev/null || true; wait "$ap" 2>/dev/null || true
  note "probe $t: $(cat "$DIAG/arena/$t".*.txt | wc -l) lines"
done
note "session done; the payload returns and the box terminates"
