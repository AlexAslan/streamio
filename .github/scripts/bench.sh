#!/usr/bin/env bash
# Runs every benchmark in the core, CLI and objectio modules at CI scale and writes the results, in the form benchstat
# reads, to <out-dir>/micro.txt and <out-dir>/e2e.txt (the raw `go test` output goes to <out-dir>/raw-*.txt).
#
# Usage: bench.sh <out-dir>   (run from the repository root)
#
# The environment can change what runs; the defaults are what CI uses.
#   STREAMIO_BENCH_SCALE  ci (default), local or large: how big the benchmark inputs are.
#   BENCH_COUNT           samples per benchmark (default 6, benchstat's minimum for a confidence interval).
#   BENCH_MICRO_TIME      how long each micro benchmark runs per sample (default 200ms).
#   BENCH_KINDS           "micro e2e" (default), or just one of them.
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

export STREAMIO_BENCH_SCALE=${STREAMIO_BENCH_SCALE:-ci}
count=${BENCH_COUNT:-6}
micro_time=${BENCH_MICRO_TIME:-200ms}
kinds=${BENCH_KINDS:-micro e2e}

# go test also prints the log lines of the code under test (BenchmarkE2E_Convert's runConvert, for one). A log line
# arrives prefixed with the current benchmark's name and a tab, which benchstat cannot parse, and it splits the result
# that follows: the name and the log text on one line, then the numbers ("<spaces>1<tab>424917 ns/op ...") on the next,
# with no name. A real result line's second tab-separated field is always the iteration count, a bare integer; a log
# line's is its text. So the filter keeps the first kind, drops the second, and puts the name back on the numbers that a
# log line cut off.
filter() {
  awk -F'\t' '
    /^(goos|goarch|pkg|cpu|PASS|FAIL|ok[[:space:]])/ { print; next }
    /^Benchmark/ {
      if (NF >= 2 && $2 ~ /^[[:space:]]*[0-9]+[[:space:]]*$/) { print; pending = "" }
      else { pending = $1 }
      next
    }
    pending != "" && /^[[:space:]]+[0-9]+\t/ { print pending "\t" $0; pending = "" }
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

    if [ -n "$micro" ] && [[ " $kinds " == *" micro "* ]]; then
      go test -run='^$' -bench="^($micro)\$" -benchmem -benchtime="$micro_time" -count="$count" -timeout=60m ./... |
        tee "$out/raw-$name-micro.txt" | filter >>"$out/micro.txt"
    fi
    if [ -n "$e2e" ] && [[ " $kinds " == *" e2e "* ]]; then
      go test -run='^$' -bench="^($e2e)\$" -benchmem -benchtime=1x -count="$count" -timeout=60m ./... |
        tee "$out/raw-$name-e2e.txt" | filter >>"$out/e2e.txt"
    fi
  )
}

# The core runs without the workspace, as it did before the other modules joined this job: with it, ./... would also
# match the packages of the two nested modules.
bench_module core . off
bench_module cli cmd/streamio ""
bench_module objectio objectio ""
