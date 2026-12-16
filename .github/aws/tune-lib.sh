# Helpers for a tuning box's payload. Nothing a tuning box measures is
# published.
#
# A tuning session lives on a bootstrap/* branch whose .github/aws/tune.sh
# replaces the ladder on main. That script sources this file and keeps only
# what is particular to the session:
#
#   set -euo pipefail
#   : "${REPO:?}" "${ENV_ID:?}" "${S3_RUN:?}" "${TTL_HOURS:?}"
#   cd "$REPO"
#   . "$REPO/.github/aws/tune-lib.sh"
#   trap ship EXIT
#   install_perf
#   "$BENCH" build spate >>"$LOG" 2>&1
#   "$BENCH" prefill --env "$ENV_ID" >>"$LOG" 2>&1
#   cell c4 spate:native --knob consumers=4 --reps 2
#
# Everything ships to logs/ under the run's prefix: ladder.log, any tuning/
# records, and diag.tar.gz with each cell's collector output and perf samples.

BENCH=$REPO/target/release/bench
PROFILE=$REPO/environments/$ENV_ID.toml
LOG=/tmp/ladder.log
DIAG=/tmp/diag
ENTRANT=$REPO/entrants/spate/entrant.toml

note() { echo "=== tune: $* ==="; }

# Every upload is a single PutObject: `aws s3 cp` goes multipart above 8 MB, and
# on this bucket's KMS key that needs kms:Decrypt, which the instance role lacks.
put() { # local-file key-under-the-run-prefix
  local b=${S3_RUN#s3://}
  aws s3api put-object --bucket "${b%%/*}" --key "${b#*/}/$2" --body "$1" >/dev/null \
    || note "upload of $2 refused"
}

# The host collector, one directory per label. Its ClickHouse polls move the
# server-side network counters, which is why only a tuning box runs it.
diag_start() { # label
  mkdir -p "$DIAG/$1"
  python3 "$REPO/.github/aws/diag.py" "$DIAG/$1" </dev/null >>"$DIAG/$1/collector.err" 2>&1 &
  echo $! > "$DIAG/collector.pid"
}
diag_stop() {
  [ -f "$DIAG/collector.pid" ] || return 0
  local pid
  pid=$(cat "$DIAG/collector.pid")
  rm -f "$DIAG/collector.pid"
  kill -TERM "$pid" 2>/dev/null || true
  for _ in $(seq 1 30); do kill -0 "$pid" 2>/dev/null || break; sleep 1; done
  kill -KILL "$pid" 2>/dev/null || true
}

# Ships whatever exists, on success or failure: the box's filesystem dies with
# it. Install it with `trap ship EXIT`.
ship() {
  diag_stop
  [ -f /tmp/entrant.orig.toml ] && cp /tmp/entrant.orig.toml "$ENTRANT"
  mkdir -p "$DIAG"
  [ -d "$REPO/tuning" ] && cp -r "$REPO/tuning" "$DIAG/tuning"
  [ -f "$LOG" ] && cp "$LOG" "$DIAG/ladder.log"
  cp "$PROFILE" "$DIAG/$ENV_ID.toml"
  if [ -d "$REPO/tuning" ]; then
    (cd "$REPO" && find tuning -type f -name '*.jsonl') | while read -r f; do
      put "$REPO/$f" "logs/$f"
    done
  fi
  [ -f "$LOG" ] && put "$LOG" logs/ladder.log
  tar -C /tmp -czf /tmp/diag.tar.gz diag
  put /tmp/diag.tar.gz logs/diag.tar.gz
}

chq() { docker exec spate-bench-clickhouse clickhouse-client --password bench -q "$1"; }

install_perf() {
  if DEBIAN_FRONTEND=noninteractive apt-get install -y -qq "linux-tools-$(uname -r)" linux-tools-common >/dev/null 2>&1; then
    note "perf: $(perf --version)"
  else
    note "perf install failed; cells run unsampled"
  fi
}

# A second checkout of this repository at <commit>, with its own harness. An
# arm image is built from the checkout the harness binary was compiled in, so a
# session that compares arm revisions needs one of these per revision.
harness_at() { # worktree commit
  git -C "$REPO" worktree add -q --detach "$1" "$2"
  (cd "$1" && CARGO_TARGET_DIR="$1/target" cargo build --release --locked -q -p spate-benchmark-harness --bin bench) >>"$LOG" 2>&1
}

# Builds the spate arm in <worktree> against <spate-rev>, or against the
# release its lock pins when the revision is empty, and tags the image
# spate-bench-spate:<tag>.
image_at() { # worktree spate-rev-or-empty tag
  if [ -n "$2" ]; then
    bash "$REPO/.github/aws/build-at.sh" "$1" "$2" >>"$LOG" 2>&1
  else
    (cd "$1" && git checkout -q -- Cargo.toml Cargo.lock && "$1/target/release/bench" build spate) >>"$LOG" 2>&1
  fi
  docker tag spate-bench-spate "spate-bench-spate:$3"
  local c
  c=$(docker create "spate-bench-spate:$3")
  docker cp "$c:/usr/local/bin/spate-arm" "/tmp/arm-$3.bin" >/dev/null
  docker rm "$c" >/dev/null
  # What the binary links, read from the binary: a leg built from the wrong
  # checkout or revision shows here before it costs a cell.
  note "image $3 links $(grep -a -o -E 'spate-core-0\.[0-9]+\.[0-9]+|checkouts/spate-[0-9a-f]+/[0-9a-f]+' "/tmp/arm-$3.bin" | sort -u | tr '\n' ' ')(mimalloc strings: $(grep -a -c mimalloc "/tmp/arm-$3.bin" || true))"
}

# For each new arm process: GLIBC_TUNABLES as the process saw it, a syscall
# count and a perf profile, SAMPLE_DELAY seconds into the drain. With
# SAMPLE_CALLERS set to a symbol, also the call graph into that symbol.
SAMPLE_DELAY=${SAMPLE_DELAY:-40}
SAMPLE_CALLERS=${SAMPLE_CALLERS:-}
sampler() { # label
  local out=$DIAG/perf/$1 n=0 seen=""
  mkdir -p "$out"
  command -v perf >/dev/null || return 0
  while :; do
    local pid
    pid=$(docker inspect -f '{{.State.Pid}}' spate-bench-sut-sut 2>/dev/null || true)
    if [ -n "$pid" ] && [ "$pid" != 0 ] && [ "$pid" != "$seen" ]; then
      seen=$pid; n=$((n + 1))
      sleep "$SAMPLE_DELAY"
      kill -0 "$pid" 2>/dev/null || continue
      tr '\0' '\n' < "/proc/$pid/environ" | grep -E '^GLIBC_TUNABLES=' > "$out/$n.env.txt" || echo "GLIBC_TUNABLES unset" > "$out/$n.env.txt"
      perf stat -x, -e 'syscalls:sys_enter_madvise,syscalls:sys_enter_munmap,syscalls:sys_enter_mmap,syscalls:sys_enter_mprotect,syscalls:sys_enter_brk,syscalls:sys_enter_futex,page-faults,context-switches' \
        -p "$pid" -o "$out/$n.stat.csv" -- sleep 5 >/dev/null 2>&1 || true
      perf record -q -F 99 -g -p "$pid" -o "$out/$n.perf" -- sleep 5 >/dev/null 2>&1 || true
      perf report -i "$out/$n.perf" --stdio --no-children --sort sym 2>/dev/null \
        | grep -E '^ +[0-9]' | head -40 > "$out/$n.top.txt" || true
      if [ -n "$SAMPLE_CALLERS" ]; then
        perf report -i "$out/$n.perf" --stdio --no-children -S "$SAMPLE_CALLERS" -G 2>/dev/null \
          | grep -v '^#' | grep -v '^$' | head -80 > "$out/$n.callers.txt" || true
      fi
      rm -f "$out/$n.perf"
    fi
    sleep 2
  done
}

# Sets one variable in the spate entrant's [env] table for the next cells, as
# a line after CONSUMERS. `ship` and `entrant_reset` put the file back.
entrant_env() { # NAME value
  [ -f /tmp/entrant.orig.toml ] || cp "$ENTRANT" /tmp/entrant.orig.toml
  sed -i "s|^CONSUMERS      = .*|&\n$1 = \"$2\"|" "$ENTRANT"
  grep -q "^$1 = \"$2\"" "$ENTRANT" || { note "entrant_env: no CONSUMERS line in $ENTRANT"; return 1; }
}
entrant_reset() {
  [ -f /tmp/entrant.orig.toml ] && cp /tmp/entrant.orig.toml "$ENTRANT"
  return 0
}

# The image the next cells run, from those image_at tagged.
use_image() { # tag
  docker tag "spate-bench-spate:$1" spate-bench-spate
}

# One measured cell: the collector and the sampler around one `bench run`, then
# the drain lines from the harness. The remaining arguments go to `bench run`.
cell() { # label bench-run-arguments...
  local label=$1 before; shift
  before=$(grep -c 'rows in .* us/row' "$LOG" 2>/dev/null || true)
  note "cell $label: $*"
  diag_start "$label"
  sampler "$label" & local sp=$!
  "$BENCH" run "$@" --env "$ENV_ID" --trigger tuning >>"$LOG" 2>&1 || note "cell $label failed; see ladder.log"
  kill "$sp" 2>/dev/null || true; wait "$sp" 2>/dev/null || true
  diag_stop
  note "cell $label: $(grep 'rows in .* us/row' "$LOG" | tail -n +$((${before:-0} + 1)) | sed -E 's/.*= ([0-9]+) rows\/s; ([0-9.]+) cores; ([0-9.]+) us\/row/\1 rows\/s \2 cores \3 us\/row/' | tr '\n' ' ')"
}
