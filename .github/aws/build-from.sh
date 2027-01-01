#!/usr/bin/env bash
# Tuning only: builds the spate arm against a spate revision with an optional
# patch on top, and a second image of it with the arena probe preloaded.
# Usage: build-from.sh <arm-worktree> <tag> <spate-rev> [patch]
# Tags spate-bench-spate:<tag> and spate-bench-spate:<tag>-probe. SPATE_GIT is
# the clone to read spate from. Each tag's source has a path of its own, so
# cargo cannot reuse one leg's objects for another.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
wt=$1 tag=$2 rev=$3 patch=${4:-}
: "${SPATE_GIT:?}"
cd "$wt"
git checkout -q -- Cargo.toml Cargo.lock entrants/spate/build.rs entrants/spate/Cargo.toml entrants/spate/src
# EVENT_PAD adds that many unread u64s to the decoded event, which moves the
# event Vec's allocations to other size classes.
python3 - "${EVENT_PAD:-0}" <<'PY'
import sys
n, p = int(sys.argv[1]), "entrants/spate/src/rows.rs"
if n:
    s = open(p).read()
    old = "    pub tags: Vec<&'a str>,\n}\n\n/// The borrowed [`SensorBatch`]"
    assert s.count(old) == 1
    open(p, "w").write(s.replace(old, old.replace("\n}\n", f"\n    /// Padding.\n    #[serde(skip)]\n    pub pad: [u64; {n}],\n}}\n", 1)))
PY
rm -rf workload/spate-src-*
# Under workload/, which the arm's Dockerfile copies and cargo does not treat as
# part of a workspace member.
src=workload/spate-src-$tag
mkdir -p "$src"
git -C "$SPATE_GIT" archive "$rev" | tar -x -C "$src"
if [ -n "$patch" ]; then git apply --directory="$src" "$patch"; fi
find "$src" -type f -exec touch {} +
python3 - "$src" <<'PY'
import re, sys
src = sys.argv[1]
s = open("Cargo.toml").read()
for c in ("spate-core", "spate-avro", "spate-kafka", "spate-clickhouse"):
    s, n = re.subn(rf"(?m)^{c} = .*$", f'{c} = {{ path = "{src}/crates/{c}" }}', s)
    assert n == 1, (c, n)
s, n = re.subn(r"(?m)^\[workspace\]$", f'[workspace]\nexclude = ["{src}"]', s)
assert n == 1, n
open("Cargo.toml", "w").write(s)
PY
# ARM_OWNED decodes into owned records: avro, or json for a JSON pipeline.
if [ -n "${ARM_OWNED:-}" ]; then python3 "$here/glibc-cause/owned-arm.py" "$src" "$ARM_OWNED"; fi
# ARM_ALLOC names another global allocator: jemalloc, mimalloc01 or mimalloc3.
if [ -n "${ARM_ALLOC:-}" ]; then python3 "$here/glibc-cause/alloc-arm.py" "$ARM_ALLOC"; fi
# build.rs reads spate-core from the lock and needs a `source`, which a path
# dependency has none of.
python3 - <<'PY'
p = "entrants/spate/build.rs"
s = open(p).read()
old = "if in_anchor && version.is_some() && source.is_some() {"
assert s.count(old) == 1
open(p, "w").write(s.replace(old, "if in_anchor && version.is_some() {"))
PY
cargo metadata --format-version 1 >/dev/null
docker build --progress=plain -f entrants/spate/Dockerfile -t "spate-bench-spate:$tag" .
docker build --progress=plain -t "spate-bench-spate:$tag-probe" -f - "$here/glibc-cause" <<DOCKER
FROM rust:1.97-bookworm AS probe
COPY arena-shim.c /
RUN gcc -O2 -Wall -Werror -Wno-format -shared -fPIC -o /arena-shim.so /arena-shim.c
FROM spate-bench-spate:$tag
COPY --from=probe /arena-shim.so /probe/arena-shim.so
ENV LD_PRELOAD=/probe/arena-shim.so ARENA_SHIM_SECS=2
DOCKER
c=$(docker create "spate-bench-spate:$tag")
docker cp "$c:/usr/local/bin/spate-arm" "/tmp/arm-$tag.bin" >/dev/null
docker rm "$c" >/dev/null
# The binary names the source it was built from. A leg that names another stops.
links=$(grep -a -o -E 'spate-src-[a-z0-9-]+/crates' "/tmp/arm-$tag.bin" | sort -u | tr '\n' ' ')
echo "image $tag links $links"
[ "$links" = "spate-src-$tag/crates " ]
