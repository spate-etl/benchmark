#!/usr/bin/env bash
# Tuning only: builds the spate arm image against spate at one git revision,
# for a bisect or for an unreleased fix.
# Usage: build-at.sh <arm-worktree> <spate-rev>
# The worktree is a checkout of this repository with its harness built in
# <arm-worktree>/target, because `bench build` builds from the checkout its
# binary was compiled in. Its spate requirements are pointed at the revision,
# the lock re-resolved, and the image built. Exit 0 if it built.
set -euo pipefail
wt=$1 rev=$2
cd "$wt"
git checkout -q -- Cargo.toml Cargo.lock
for c in spate-core spate-avro spate-kafka spate-clickhouse; do
  sed -i -E "s|^$c = .*|$c = { git = \"https://github.com/spate-etl/spate\", rev = \"$rev\" }|" Cargo.toml
done
grep -q "rev = \"$rev\"" Cargo.toml
cargo metadata --format-version 1 >/dev/null
"$wt/target/release/bench" build spate
