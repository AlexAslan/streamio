# Benchmarks

Measured on Apple M3 Max, `GOMAXPROCS=16`. Rerun before using for capacity planning.

| Benchmark | File | What it answers |
|---|---|---|
| `BenchmarkProcessFile_ParquetFormats*` | `format_bench_test.go` | What raw passthrough buys over the generic JSON-decode route, across schema shapes, row-group sizes, and worker counts. |
| `BenchmarkNDJSONProcess*` | `internal/jsonio/ndjson_bench_test.go` | NDJSON throughput across document sizes and buffer sizes. |
| `BenchmarkProcess_Dispatch` | `streamio_bench_test.go` | `ProcessFile`'s own format-detection/routing overhead, isolated from decode/encode cost. |
| `BenchmarkEncoder_BatchVsStreaming` | `internal/parquetio/encoder_bench_test.go` | Whether the CLI's single-continuous-file Parquet output (`streamingEncoder`) costs anything over the library's default one-file-per-batch encoder. |
| `BenchmarkStreamingEncoder_MemoryBoundedness` | `internal/parquetio/encoder_bench_test.go` | Whether streaming output's per-flush memory actually stays bounded as total output size grows. |
| `BenchmarkTransformRecord_RenameAndDrop` | `internal/options/transform_bench_test.go` | Per-record cost of `WithTransforms`' rename/drop hook, across record widths. |
| `BenchmarkRunConvert` | `cmd/streamio/convert_bench_test.go` | CLI end-to-end throughput, all 5×5 = 25 in→out pairs, 20,000 rows. |
| `BenchmarkRunConvert_LargeScale` | `cmd/streamio/convert_bench_test.go` | Same 25 pairs, 10,000,000 rows. Not run by default. |

## Batch-per-file vs. single continuous file (Parquet output)

```
go test ./internal/parquetio/... -bench=BenchmarkEncoder_BatchVsStreaming -benchmem -run '^$'
```

| batch size | encoder | ns/row | B/op | allocs/op |
|---|---|---|---|---|
| 100 | default (one file per batch) | 967 | 133,458 | 269 |
| 100 | streaming (single file) | 533 | 119,201 | 264 |
| 1,000 | default | 207 | 415,720 | 274 |
| 1,000 | streaming | 166 | 313,440 | 271 |
| 10,000 | default | 160 | 4,639,659 | 317 |
| 10,000 | streaming | 163 | 4,617,913 | 317 |

## Streaming output's memory boundedness

```
go test ./internal/parquetio/... -bench=BenchmarkStreamingEncoder_MemoryBoundedness -run '^$'
```

| batch size | total rows | row groups | max single flush | `Finalize` trailer |
|---|---|---|---|---|
| 100 | 10,000 | 100 | 32,768 B | 84,674 B |
| 100 | 100,000 | 1,000 | 32,768 B | 631,939 B |
| 100 | 1,000,000 | 10,000 | 32,768 B | 6,334,203 B |
| 100,000 | 100,000,000 | 1,000 | 5,931,008 B | 2,141,220 B |

parquet-go caps a file at 32,767 row groups (`math.MaxInt16`); choose `--batch-size` so total rows ÷
batch size stays well under that.

## Record-transform overhead

```
go test ./internal/options/... -bench=BenchmarkTransformRecord_RenameAndDrop -benchmem -run '^$'
```

| record width | ns/op | B/op |
|---|---|---|
| 4 fields | 342 | 0 |
| 16 fields | 687 | 0 |
| 64 fields | 1,715 | 0 |

## CLI end-to-end

Allocations per run are low because decoders and encoders reuse per-worker, per-batch memory (see
[architecture.md](architecture.md#batch-lifetime-and-reuse)). Allocation is a
small fraction of an allocation per row for CSV/TSV/Parquet/Arrow output (`json→csv` is about 0.004
allocs/row at 10,000,000 rows). `json→json` still allocates about two per row, since it hands each
line to the handler.

```
go test ./cmd/streamio/... -bench=BenchmarkRunConvert -benchmem -run '^$'
```

**20,000 rows:**

| in → out | ns/row | B/op | allocs/op |
|---|---|---|---|
| json→json | 44.1 | 2,111,357 | 40,101 |
| json→parquet | 324.4 | 1,763,108 | 2,787 |
| json→csv | 315.4 | 1,432,802 | 1,214 |
| json→tsv | 315.5 | 1,432,776 | 1,214 |
| json→arrow | 285.4 | 2,830,828 | 3,445 |
| parquet→json | 203.1 | 2,123,319 | 42,749 |
| parquet→parquet | 171.1 | 1,565,133 | 4,361 |
| parquet→csv | 168.2 | 1,256,356 | 2,793 |
| parquet→tsv | 169.2 | 1,255,546 | 2,793 |
| parquet→arrow | 143.5 | 2,696,414 | 5,047 |
| csv→json | 211.8 | 2,470,276 | 61,173 |
| csv→parquet | 186.5 | 1,731,651 | 22,726 |
| csv→csv | 165.8 | 1,452,685 | 21,220 |
| csv→tsv | 166.5 | 1,452,807 | 21,221 |
| csv→arrow | 152.1 | 2,964,550 | 23,798 |
| tsv→json | 215.6 | 2,470,241 | 61,173 |
| tsv→parquet | 188.5 | 1,735,691 | 22,727 |
| tsv→csv | 171.8 | 1,452,878 | 21,221 |
| tsv→tsv | 171.8 | 1,452,785 | 21,221 |
| tsv→arrow | 153.6 | 2,964,556 | 23,798 |
| arrow→json | 223.3 | 2,383,214 | 62,239 |
| arrow→parquet | 187.4 | 1,867,591 | 23,866 |
| arrow→csv | 181.8 | 1,525,791 | 22,290 |
| arrow→tsv | 180.2 | 1,525,830 | 22,290 |
| arrow→arrow | 144.4 | 2,923,720 | 24,521 |

**10,000,000 rows** (`BenchmarkRunConvert_LargeScale`, not run by default —
`go test ./cmd/streamio/... -bench=BenchmarkRunConvert_LargeScale -benchmem -run '^$' -timeout=30m`; median of 2 runs):

| in → out | ns/row | B/op | allocs/op |
|---|---|---|---|
| json→json | 42.4 | 787,339,288 | 20,019,651 |
| json→parquet | 302.0 | 265,599,996 | 384,382 |
| json→csv | 321.9 | 232,791,744 | 40,240 |
| json→tsv | 321.7 | 232,793,596 | 40,243 |
| json→arrow | 274.9 | 972,716,000 | 622,234 |
| parquet→json | 203.3 | 1,038,256,832 | 20,553,122 |
| parquet→parquet | 155.7 | 536,832,856 | 916,919 |
| parquet→csv | 164.2 | 508,384,316 | 572,585 |
| parquet→tsv | 166.2 | 508,426,548 | 572,607 |
| parquet→arrow | 124.3 | 1,244,601,332 | 1,155,291 |
| csv→json | 192.2 | 1,020,897,328 | 30,020,734 |
| csv→parquet | 163.9 | 487,595,492 | 10,364,034 |
| csv→csv | 155.6 | 464,804,432 | 10,040,271 |
| csv→tsv | 156.1 | 464,805,080 | 10,040,273 |
| csv→arrow | 121.7 | 1,329,987,488 | 10,722,265 |
| tsv→json | 193.1 | 1,020,898,064 | 30,020,734 |
| tsv→parquet | 164.2 | 487,639,348 | 10,364,030 |
| tsv→csv | 156.3 | 464,805,136 | 10,040,274 |
| tsv→tsv | 155.1 | 464,804,672 | 10,040,271 |
| tsv→arrow | 123.8 | 1,329,987,536 | 10,722,266 |
| arrow→json | 213.8 | 1,176,537,404 | 30,290,689 |
| arrow→parquet | 163.2 | 663,719,896 | 10,657,538 |
| arrow→csv | 174.5 | 621,884,760 | 10,310,231 |
| arrow→tsv | 174.2 | 621,883,464 | 10,310,218 |
| arrow→arrow | 140.8 | 1,361,794,304 | 10,892,281 |
