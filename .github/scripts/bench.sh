#!/usr/bin/env bash
# Runs every benchmark in the core, CLI and objectio modules at CI scale and writes the results, in the form benchstat
# reads, to <out-dir>/micro.txt and <out-dir>/e2e.txt (the raw `go test` output goes to <out-dir>/raw-*.txt).
#
# Usage: bench.sh <out-dir>   (run from the repository root)
#
# BenchmarkE2E_* are whole runs: one iteration each (-benchtime=1x). Every other benchmark is a micro benchmark and runs
# for a fixed time, since one iteration of a nanosecond-scale benchmark says nothing.
#
# The workflow copies this script out of the checkout before it switches to the base commit, so it also runs there.
set -euo pipefail

mkdir -p "${1:?usage: bench.sh <out-dir>}"
out=$(cd "$1" && pwd)
root=$(pwd)
: >"$out/micro.txt"
: >"$out/e2e.txt"

export STREAMIO_BENCH_SCALE=ci

# go test also prints the log lines of the code under test (BenchmarkE2E_Convert's runConvert, for one), each prefixed
# with the current benchmark's name and a tab, which benchstat cannot parse. A real result line's second tab-separated
# field is always the iteration count, a bare integer; a log line's is its text. So only lines of the first kind pass.
filter() {
  awk -F'\t' '
    /^(goos|goarch|pkg|cpu|PASS|FAIL|ok[[:space:]])/ { print; next }
    /^Benchmark/ { if (NF >= 2 && $2 ~ /^[[:space:]]*[0-9]+[[:space:]]*$/) print }
  '
}

# The CLI and objectio modules need the workspace to build against this checkout of the core. go.work is gitignored, so
# it survives the workflow's checkout of the base commit.
[ -f go.work ] || go work init . ./cmd/streamio ./objectio

# bench_module <name> <dir> <GOWORK value>
bench_module() {
  local name=$1 dir=$2 gowork=$3
  (
    cd "$root/$dir"
    export GOWORK=$gowork

    # _LargeScale benchmarks existed before STREAMIO_BENCH_SCALE and are far too slow here; this keeps them out when the
    # base commit predates it.
    local names micro e2e
    names=$(go test -list '^Benchmark' ./... | grep '^Benchmark' | grep -v '_LargeScale$' | sort -u || true)
    micro=$(grep -v '^BenchmarkE2E_' <<<"$names" | paste -sd '|' - || true)
    e2e=$(grep '^BenchmarkE2E_' <<<"$names" | paste -sd '|' - || true)

    if [ -n "$micro" ]; then
      go test -run='^$' -bench="^($micro)\$" -benchmem -benchtime=200ms -count=6 -timeout=20m ./... |
        tee "$out/raw-$name-micro.txt" | filter >>"$out/micro.txt"
    fi
    if [ -n "$e2e" ]; then
      go test -run='^$' -bench="^($e2e)\$" -benchmem -benchtime=1x -count=6 -timeout=20m ./... |
        tee "$out/raw-$name-e2e.txt" | filter >>"$out/e2e.txt"
    fi
  )
}

# The core runs without the workspace, as it did before the other modules joined this job: with it, ./... would also
# match the packages of the two nested modules.
bench_module core . off
bench_module cli cmd/streamio ""
bench_module objectio objectio ""
