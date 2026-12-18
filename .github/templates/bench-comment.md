## Benchmark Results

**Base:** `${BASE_SHORT}` → **HEAD:** `${HEAD_SHORT}`

Core, CLI and objectio, at the CI scale (`STREAMIO_BENCH_SCALE=ci`) on a shared runner, so small differences are noise:
read a change only when benchstat gives it a percentage and a p-value below 0.05. A benchmark that exists on only one
side (a new or renamed one) shows no comparison.

### End-to-end

Whole runs (`BenchmarkE2E_*`), six samples of one iteration each. Higher `MB/s` is better; lower is better for the rest.

```
${BENCHSTAT_E2E}
```

### Micro

Everything else, six samples of 200 ms each.

```
${BENCHSTAT_MICRO}
```

The full raw `go test -bench` output for both runs is attached to this workflow run's `bench-comment` artifact
(retained for 1 day).

---
*Last updated for commit `${HEAD_SHORT}`*
