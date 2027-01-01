#!/usr/bin/env bash
# bootstrap/spate-glibc-allocators only, not for merge: how the arm runs on
# other allocators, and what holds a healthy build at about 36M rows/s. Nothing
# this box measures is published.
#
# Legs, all on the spate 0.6.0 arm:
#   v060-*  spate 0.6.0, which glibc 2.41 slows to about 19M rows/s
#   main-*  spate main, where #2782 reverted the encoder change
# on jemalloc (tikv-jemallocator 0.8.0), mimalloc01 (mimalloc 0.1.52) and
# mimalloc3 (mimalloc 3.7.3). main alone is glibc. The records hold each
# drain's peak memory.
#
# The limit cells run main with a second Kafka consumer, then with the target
# table's storage removed. A rate that rises with the second consumer puts the
# limit on the source, and one that rises without storage puts it on ClickHouse.
set -euo pipefail

: "${REPO:?}" "${ENV_ID:?}" "${S3_RUN:?}" "${TTL_HOURS:?}"
cd "$REPO"
. "$REPO/.github/aws/tune-lib.sh"
trap ship EXIT

install_perf
ARM=/opt/arm-v060
harness_at "$ARM" 6bb1c3b
export SPATE_GIT=/opt/spate
git clone -q https://github.com/spate-etl/spate "$SPATE_GIT"
V060=v0.6.0
MAIN=a83773bf7
build() { # tag rev, with ARM_ALLOC from the caller
  bash "$REPO/.github/aws/build-from.sh" "$ARM" "$@" >>"$LOG" 2>&1
  note "$(grep "^image $1 links" "$LOG" | tail -1)(jemalloc strings: $(grep -a -c jemalloc "/tmp/arm-$1.bin" || true), mimalloc strings: $(grep -a -c mimalloc "/tmp/arm-$1.bin" || true))"
}
build main "$MAIN"
for a in jemalloc mimalloc01 mimalloc3; do
  ARM_ALLOC=$a build "main-$a" "$MAIN"
  ARM_ALLOC=$a build "v060-$a" "$V060"
done

note "prefilling the run-mode corpus"
"$BENCH" prefill --env "$ENV_ID" >>"$LOG" 2>&1

leg() { # image label [bench run arguments]
  use_image "$1"
  cell "$1-$2" spate:native --reps 1 "${@:3}"
}
# What holds main at about 36M, with the published shape beside it.
leg main 1
leg main c2 --knob consumers=2
# Allocators on main.
for l in main-jemalloc main-mimalloc01 main-mimalloc3; do leg $l 1; done
for l in main-mimalloc3 main-mimalloc01 main-jemalloc; do leg $l 2; done
leg main 2
# Allocators on 0.6.0, against the 19M that glibc gives it.
for l in v060-jemalloc v060-mimalloc01 v060-mimalloc3; do leg $l 1; done
for l in v060-mimalloc3 v060-mimalloc01 v060-jemalloc; do leg $l 2; done
# Last: a null-sink run leaves the target table without storage.
export BENCH_NULL_SINK=1
leg main null
note "session done; the payload returns and the box terminates"
