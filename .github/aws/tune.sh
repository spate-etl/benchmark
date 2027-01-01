#!/usr/bin/env bash
# bootstrap/spate-glibc-cause only, not for merge: what halves the arm's
# throughput under glibc on spate 0.6.0, and what each fix is worth. Nothing
# this box measures is published.
#
# Legs, all on the spate 0.6.0 arm:
#   v060           spate 0.6.0 as released
#   v060-hint      with the Avro decoder passing an array's length to serde
#   v060-plain     v060 on glibc 2.41 built here
#   v060-backport  v060 on that glibc with upstream commit cd33535002 alone
#   main           spate main, where #2782 reverted the encoder change
#   main-hint      main with the decoder change
#   main-p5, main-p5-hint        the same with a 128-byte decoded event
#   main-owned, main-owned-hint  the same with every string owned
# The theory under test: glibc 2.41's realloc keeps a pipeline thread growing
# its event Vec in another thread's arena, under that arena's lock. The
# decoder change costs more instructions for records of many small owned
# strings, which the owned legs price.
#
# Timed cells come first, each group interleaved. The probe cells follow and
# count the threads in that state; their rates are not compared.
set -euo pipefail

: "${REPO:?}" "${ENV_ID:?}" "${S3_RUN:?}" "${TTL_HOURS:?}"
cd "$REPO"
. "$REPO/.github/aws/tune-lib.sh"
trap ship EXIT
mkdir -p "$DIAG/arena"
# The sampler in tune-lib.sh reads it.
# shellcheck disable=SC2034
SAMPLE_CALLERS=queued_spin_lock_slowpath

install_perf
ARM=/opt/arm-v060
harness_at "$ARM" 6bb1c3b
export SPATE_GIT=/opt/spate
git clone -q https://github.com/spate-etl/spate "$SPATE_GIT"
V060=v0.6.0
MAIN=a83773bf7
CAUSE=$REPO/.github/aws/glibc-cause
HINT=$CAUSE/array-length-first.patch

docker build --progress=plain -t glibc-pair "$CAUSE/glibc" >>"$LOG" 2>&1 & glibc=$!
build() { # tag rev [patch], with EVENT_PAD and ARM_OWNED from the caller
  bash "$REPO/.github/aws/build-from.sh" "$ARM" "$@" >>"$LOG" 2>&1
  note "$(grep "^image $1 links" "$LOG" | tail -1)"
}
build v060 "$V060"
build v060-hint "$V060" "$HINT"
build main "$MAIN"
build main-hint "$MAIN" "$HINT"
EVENT_PAD=5 build main-p5 "$MAIN"
EVENT_PAD=5 build main-p5-hint "$MAIN" "$HINT"
ARM_OWNED=avro build main-owned "$MAIN"
ARM_OWNED=avro build main-owned-hint "$MAIN" "$HINT"
wait "$glibc"
libdir=/usr/lib/$(uname -m)-linux-gnu
for v in plain backport; do
  for probe in "" -probe; do
    docker build -q -t "spate-bench-spate:v060-$v$probe" - >>"$LOG" 2>&1 <<DOCKER
FROM spate-bench-spate:v060$probe
COPY --from=glibc-pair /pick/$v/ $libdir/
DOCKER
  done
  note "glibc $v: $(docker run --rm "glibc-pair" sha256sum "/pick/$v/libc.so.6" | cut -c1-16) in the image: $(docker run --rm --entrypoint "$libdir/libc.so.6" "spate-bench-spate:v060-$v" | head -1)"
done

note "prefilling the run-mode corpus"
"$BENCH" prefill --env "$ENV_ID" >>"$LOG" 2>&1

leg() { # image label
  use_image "$1"
  cell "$1-$2" spate:native --reps 1
}
# A: what halves 0.6.0, and whether either fix recovers it.
for l in v060 v060-hint v060-backport v060-plain; do leg $l 1; done
for l in v060-plain v060-backport v060-hint v060; do leg $l 2; done
# B: what the decoder change is worth on main.
for l in main main-hint main-p5 main-p5-hint; do leg $l 1; done
for l in main-p5-hint main-p5 main-hint main; do leg $l 2; done
# B2: what it costs a record of owned strings.
leg main-owned 1; leg main-owned-hint 1; leg main-owned-hint 2; leg main-owned 2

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
for t in v060 v060-hint v060-backport main main-p5 main-p5-hint; do
  use_image "$t-probe"
  arena_log "$t" & ap=$!
  cell "probe-$t" spate:native --reps 1
  kill "$ap" 2>/dev/null || true; wait "$ap" 2>/dev/null || true
  note "probe $t: $(cat "$DIAG/arena/$t".*.txt | wc -l) lines"
done
note "session done; the payload returns and the box terminates"
