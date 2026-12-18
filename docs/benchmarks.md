# Benchmarks

Measured on an Apple M3 Max (`GOMAXPROCS=16`), Go 1.27.3, at commit `6cd4681`, on 2026-12-18. Every figure is the median
of 3 samples at the `local` scale (see [Running them](#running-them)), except the large-scale ones, which are the median
of 2. Treat them as a guide to relative cost on one machine, not as capacity planning: rerun on yours.

- [Running them](#running-them)
- [What is covered](#what-is-covered)
- [Reading the formats](#reading-the-formats): raw passthrough, record path, writing, filtering, profiling, consuming
- [Compressed input](#compressed-input)
- [Remote objects](#remote-objects)
- [Parts](#parts): the Parquet encoder, record transforms, the splitter
- [CLI end to end](#cli-end-to-end)
- [At the large scale](#at-the-large-scale)
- [Reading CI's comment](#reading-the-comment-on-a-pull-request)
- [Renamed benchmarks](#renamed-benchmarks)

## Running them

One script runs everything, in the core, the CLI and `objectio` modules, and it is the script CI runs, so a local result
is comparable with the comment on a pull request:

```
make bench          # local scale, one sample each: about 90 seconds
make bench-ci       # as CI runs it: CI scale, six samples each
make bench-large    # the end-to-end benchmarks at the large scale (millions of rows)
```

The results land in `build/bench/<scale>/` as `micro.txt` and `e2e.txt` (benchstat's input) and `raw-*.txt`. To run one
benchmark, use `go test` directly:

```
STREAMIO_BENCH_SCALE=local go test -run '^$' -bench 'E2E_Read' -benchtime=1x -benchmem .
```

Two kinds of benchmark, told apart by name:

- `BenchmarkE2E_<Case>` runs a whole file or conversion. CI runs one iteration per sample (`-benchtime=1x`).
- `Benchmark<Area>_<Case>` is everything else: a decoder, an encoder, a splitter. They run for a fixed time per sample.

`STREAMIO_BENCH_SCALE` sets how big the inputs are:

| Scale | For | Rows (typical) |
|---|---|---|
| `ci` | the pull-request comparison | tens of thousands |
| `local` (default) | a developer's machine | 100,000 to 400,000 |
| `large` | where large-input behaviour shows | 2,000,000 to 10,000,000 |

The script's other knobs are `BENCH_COUNT` (samples, default 6), `BENCH_MICRO_TIME` (default `200ms`) and `BENCH_KINDS`
(`micro e2e`). To compare two commits, run the script at each and give both `micro.txt` (or `e2e.txt`) files to
[benchstat](https://pkg.go.dev/golang.org/x/perf/cmd/benchstat). Use six or more samples: with fewer, benchstat cannot
give a confidence interval.

The inputs come from `internal/benchdata`: one logical dataset (id, level, host, message, score) written in every
format, so a number for NDJSON and one for Parquet describe the same rows.

## What is covered

| Path | Benchmark | Where |
|---|---|---|
| Read each format, raw passthrough and record path | `E2E_Read` | `matrix_bench_test.go` |
| Write each format | `E2E_Write` | `matrix_bench_test.go` |
| Filter (`--where`) at 1%, 50% and 99% | `E2E_Filter` | `matrix_bench_test.go` |
| Profile (`stats`), column and record path, unique and repeated values | `E2E_Profile`, `E2E_ProfileRepeated` | `matrix_bench_test.go` |
| `ConsumeColumns` and `ConsumeFile` | `E2E_Consume` | `matrix_bench_test.go` |
| Compressed text: 6 codecs (not bzip2, which no benchmark can write), 3 formats, 3 modes | `E2E_CompressedInput` | `compressed_bench_test.go` |
| Compressed Parquet | `E2E_CompressedParquet` | `compressed_bench_test.go` |
| Parquet shapes, row-group sizes, workers | `E2E_ParquetFormats`, `E2E_ParquetRowGroupSize`, `E2E_ParquetWorkers` | `format_bench_test.go` |
| Routing overhead of `ProcessFile` | `Process_Dispatch`, `Process_NDJSON`, `SizeGuard_ReadAt` | `streamio_bench_test.go` |
| The stream splitter | `Splitter_Throughput`, `Splitter_Callers`, `Splitter_FirstChunk` | `internal/streamsplit` |
| A remote object behind a delayed reader | `E2E_RemoteObject` (`E2E_Remote` for your own file) | `rangeio` |
| `https` open and read | `E2E_OpenRead` | `objectio` |
| The Parquet encoder | `Encoder_BatchVsStreaming`, `E2E_StreamingEncoderMemory` | `internal/parquetio` |
| Record transforms | `TransformRecord_RenameAndDrop` | `internal/options` |
| Decoders, encoders, pool, profile counters, expressions | `RecordDecoder_DecodeAll`, `ObjectDecoder_*`, `Encoder_EncodeBatch`, `NDJSON_Process*`, `RunRaw_Dispatch`, `Collector_*`, `Counter_*`, `Merge_*`, `Expr_Match`, `NewReader_Gzip` | each `internal/` package |
| CLI: all 25 format pairs, compressed input, stats, compressed output | `E2E_Convert`, `E2E_ConvertCompressed`, `E2E_Stats`, `FileWriter_Compressed` | `cmd/streamio` |

## Reading the formats

100,000 rows, 16 workers, output in the same format as the input. *Raw* copies bytes without decoding rows; *records*
decodes every row and encodes it again (forced with an identity transform). MB/s is input size over time.

| Format | raw MB/s | records MB/s | raw is faster by |
|---|---|---|---|
| NDJSON | 2,970 | 1,023 | 2.9× |
| CSV | 2,498 | 622 | 4.0× |
| TSV | 2,659 | 789 | 3.4× |
| Parquet | 4,608 | 964 | 4.8× |
| Arrow | 963 | 952 | none |

Arrow has no raw advantage here: its raw route still walks the record batches.

**Writing.** One NDJSON file converted to each output (MB/s of input):

| Output | MB/s | Output size |
|---|---|---|
| NDJSON | 3,182 | 12.6 MB |
| Parquet | 1,093 | 8.7 MB |
| TSV | 1,038 | 8.0 MB |
| Arrow | 956 | 9.7 MB |
| CSV | 931 | 8.2 MB |

**Filtering.** `--where "id < N"` keeping a share of the rows (MB/s of input):

| Keep | NDJSON | Parquet |
|---|---|---|
| 1% | 1,331 | 1,667 |
| 50% | 1,063 | 1,022 |
| 99% | 994 | 902 |

Dropping rows early saves the encoder, so the fewer rows pass, the faster the run.

**Profiling.** `stats` counts distinct values, so how many there are decides the cost. `E2E_Profile` uses the shared
dataset, whose `id` and `message` are unique in every row; `E2E_ProfileRepeated` repeats them every 1,000 rows. Parquet
and Arrow run both ways: the column path reads typed vectors, the record path decodes a record per row.

| Input | unique values: records MB/s | columns MB/s | repeated values: records MB/s | columns MB/s |
|---|---|---|---|---|
| NDJSON | 567 | n/a | n/a | n/a |
| CSV | 448 | n/a | n/a | n/a |
| TSV | 431 | n/a | n/a | n/a |
| Parquet | 446 | 391 | 1,247 | 2,641 |
| Arrow | 503 | 514 | 1,211 | 3,193 |

With repeated values the column path is 2.1× (Parquet) to 2.6× (Arrow) faster. With every value unique it is level on
Arrow and about 12% slower on Parquet: it still renders each distinct value to text, which the record path has done
already. (Before the merge was changed to render straight into the merged table, the unique case was 30% slower than
records, because every distinct value was inserted twice.) MB/s is of the file's size, and the repeated files are
smaller, so compare the two columns of one row, not the two halves of the table.

Reading into a consumer that only counts rows shows what the column path saves when no per-row work follows:

| Input | `ConsumeFile` (records) MB/s | `ConsumeColumns` MB/s |
|---|---|---|
| Parquet | 2,203 | 10,240 |
| Arrow | 2,032 | 9,857 |

## Compressed input

100,000 rows (about 16 MB uncompressed), 16 workers, MB/s of uncompressed data and time to the first row. Three modes:
*buffered* keeps the decompressed input in memory, *spooled* writes it to a temp file first (what a large input did
before streaming), *streamed* decodes while it decompresses.

**NDJSON:**

| Codec | buffered | spooled | streamed | first row, buffered | first row, streamed |
|---|---|---|---|---|---|
| gzip | 1,590 | 1,175 | 1,899 | 6.3 ms | 0.23 ms |
| zstd | 2,095 | 1,425 | 2,932 | 4.9 ms | 0.30 ms |
| lz4 | 2,761 | 1,577 | 2,890 | 3.7 ms | 0.96 ms |
| snappy | 1,801 | 1,373 | 2,536 | 5.1 ms | 0.20 ms |
| brotli | 1,266 | 982 | 1,479 | 8.2 ms | 0.94 ms |
| xz | 261 | 249 | 282 | 46 ms | 6.4 ms |

**CSV** (TSV is within a few percent of it):

| Codec | buffered | spooled | streamed | first row, buffered | first row, streamed |
|---|---|---|---|---|---|
| gzip | 617 | 484 | 665 | 5.2 ms | 0.70 ms |
| zstd | 714 | 551 | 752 | 3.9 ms | 1.0 ms |
| lz4 | 744 | 594 | 768 | 3.7 ms | 2.0 ms |
| snappy | 702 | 571 | 770 | 3.5 ms | 0.67 ms |
| brotli | 505 | 428 | 560 | 8.3 ms | 1.6 ms |
| xz | 177 | 165 | 179 | 39 ms | 6.4 ms |

What it shows: streaming starts delivering rows 2 to 25 times sooner than the other modes, and is at least as fast as
buffering in every cell, with spooling slowest. The streamed columns were measured after the chunk size for a stream
was cut from 4 MiB to 1 MiB. At 4 MiB a 16 MB input was only a handful of chunks, too few to keep 16 workers busy, and
CSV and TSV streamed at about half the speed of buffering (gzip CSV 306 MB/s against 617). Sweeping the chunk size on
that case gave 850 MB/s at 256 KiB, 770 at 512 KiB, 670 at 1 MiB, 480 at 2 MiB and 315 at 4 MiB; at 2,000,000 rows 1 MiB
is the best or level, and with 1 or 4 workers it is no worse. NDJSON is limited by inflate speed (about 2,000 MB/s for
gzip here), so it barely depends on the chunk size.

Compressed Parquet cannot stream, so it is held in memory or spooled: gzip 631 MB/s buffered and 512 spooled, zstd 724
and 565.

## Remote objects

A file served behind a reader that delays every request by 5 ms, read with 16 workers and a 1 MiB block size.

| Object | MB/s | requests | fetched | first row |
|---|---|---|---|---|
| NDJSON | 1,269 | 25 | 100% | 6.0 ms |
| NDJSON, gzip | 82 (of compressed bytes) | 2 | 100% | 5.6 ms |
| Parquet | 666 | 16 | 100% | 17.8 ms |

`objectio` opening an `https` object (about 35 MB of NDJSON, 5 ms per request), by block size and read-ahead:

| Block size | read-ahead 0 | read-ahead 4 | requests |
|---|---|---|---|
| 256 KiB | 37 MB/s | 149 MB/s | 138 |
| 1 MiB | 129 MB/s | 362 MB/s | 35 |
| 4 MiB | 364 MB/s | 605 MB/s | 9 |

Fewer, larger requests win when each one has a fixed delay, and read-ahead hides the delay of the next block.

## Parts

### Batch-per-file vs. single continuous file (Parquet output)

```
go test ./internal/parquetio/... -bench=BenchmarkEncoder_BatchVsStreaming -benchmem -run '^$'
```

| batch size | encoder | ns/row | B/op | allocs/op |
|---|---|---|---|---|
| 100 | default (one file per batch) | 473 | 135,600 | 281 |
| 100 | streaming (single file) | 394 | 121,300 | 277 |
| 1,000 | default | 206 | 423,400 | 287 |
| 1,000 | streaming | 178 | 317,900 | 284 |
| 10,000 | default | 164 | 4,630,000 | 329 |
| 10,000 | streaming | 167 | 4,636,000 | 330 |

### Streaming output's memory boundedness

```
go test ./internal/parquetio/... -bench=BenchmarkE2E_StreamingEncoderMemory -run '^$'
```

| batch size | total rows | row groups | max single flush | `Finalize` trailer |
|---|---|---|---|---|
| 100 | 10,000 | 100 | 32,768 B | 85,070 B |
| 100 | 100,000 | 1,000 | 32,768 B | 635,900 B |
| 100 | 1,000,000 | 10,000 | 32,768 B | 6,374,000 B |
| 100,000 | 100,000,000 | 1,000 | 5,931,000 B | 2,204,000 B |

parquet-go caps a file at 32,767 row groups (`math.MaxInt16`); choose `--batch-size` so total rows ÷ batch size stays well
under that. The 100,000,000-row case runs only at the `local` and `large` scales.

### Record-transform overhead

```
go test ./internal/options/... -bench=BenchmarkTransformRecord_RenameAndDrop -benchmem -run '^$'
```

| record width | ns/op | B/op |
|---|---|---|
| 4 fields | 102 | 0 |
| 16 fields | 247 | 0 |
| 64 fields | 699 | 0 |

### The splitter

`streamsplit` cuts a decompressed stream into row-aligned chunks, on one thread. Over 400,000 rows (about 60 MB) of text
held in memory:

| Input | chunk 256 KiB | chunk 1 MiB | chunk 4 MiB |
|---|---|---|---|
| NDJSON (newline search) | 52.6 GB/s | 52.5 GB/s | 50.3 GB/s |
| CSV (quote-aware) | 28.0 GB/s | 28.0 GB/s | 27.5 GB/s |

The splitter is far from the limit: decompressing and decoding, at 1 to 3 GB/s end to end, is the bottleneck. With 1, 4 or 16 callers taking
chunks it hands out 50, 45 and 44 GB/s, so taking turns costs little. The first chunk, which is small on purpose, takes
about 55 µs.

## CLI end to end

Allocations per run are low because decoders and encoders reuse per-worker, per-batch memory (see
[architecture.md](architecture.md#batch-lifetime-and-reuse)). Allocation is a small fraction of an allocation per row
for CSV/TSV/Parquet/Arrow output. `json→json` still allocates about two per row, since it hands each line to the handler.

```
make bench   # or: go test ./cmd/streamio/... -bench=BenchmarkE2E_Convert -benchmem -run '^$'
```

**20,000 rows:**

| in → out | ns/row | B/op | allocs/op |
|---|---|---|---|
| json→json | 40.7 | 2,113,000 | 40,110 |
| json→parquet | 347.4 | 1,818,000 | 2,851 |
| json→csv | 327.0 | 1,434,000 | 1,214 |
| json→tsv | 327.5 | 1,434,000 | 1,220 |
| json→arrow | 312.0 | 2,833,000 | 3,450 |
| parquet→json | 212.7 | 2,188,000 | 43,380 |
| parquet→parquet | 167.4 | 1,661,000 | 4,446 |
| parquet→csv | 156.8 | 1,247,000 | 2,819 |
| parquet→tsv | 158.9 | 1,287,000 | 2,820 |
| parquet→arrow | 141.9 | 2,669,000 | 5,058 |
| csv→json | 201.2 | 2,471,000 | 61,180 |
| csv→parquet | 183.1 | 1,776,000 | 22,810 |
| csv→csv | 154.0 | 1,455,000 | 21,230 |
| csv→tsv | 158.8 | 1,454,000 | 21,230 |
| csv→arrow | 131.4 | 2,965,000 | 23,800 |
| tsv→json | 194.0 | 2,470,000 | 61,170 |
| tsv→parquet | 181.4 | 1,777,000 | 22,820 |
| tsv→csv | 157.3 | 1,454,000 | 21,230 |
| tsv→tsv | 159.3 | 1,454,000 | 21,230 |
| tsv→arrow | 139.3 | 2,965,000 | 23,800 |
| arrow→json | 209.1 | 2,384,000 | 62,250 |
| arrow→parquet | 171.9 | 1,909,000 | 23,920 |
| arrow→csv | 166.6 | 1,527,000 | 22,290 |
| arrow→tsv | 166.2 | 1,527,000 | 22,300 |
| arrow→arrow | 130.8 | 2,924,000 | 24,520 |

Compressed input through the CLI (20,000 rows): gzip→json 1.8 ms, gzip→parquet 7.4 ms, zstd→json 2.8 ms, zstd→parquet
7.6 ms. `stats` over the same rows takes 7.6 ms. Writing 150,000 distinct documents through a compressing output (every codec the CLI can write; bzip2 is read-only):

| Codec | time | output |
|---|---|---|
| snappy | 5 ms | 7.7 MB |
| lz4 | 35 ms | 7.2 MB |
| zstd | 38 ms | 4.5 MB |
| gzip | 85 ms | 4.6 MB |
| brotli | 613 ms | 4.6 MB |
| xz | 1,097 ms | 4.9 MB |

## At the large scale

Measured with `make bench-large` (2 samples). Reading and compressed input use 2,000,000 rows, and the CLI conversions
use 10,000,000.

**Reading the formats**, 2,000,000 rows, 16 workers, same-format output (MB/s):

| Format | raw | records |
|---|---|---|
| NDJSON | 3,266 | 1,454 |
| CSV | 2,077 | 1,201 |
| TSV | 1,974 | 1,540 |
| Parquet | 9,570 | 1,292 |
| Arrow | 1,827 | 1,911 |

**Compressed input**, 2,000,000 rows (about 340 MB uncompressed), 16 workers, MB/s of uncompressed data. Above the 64 MiB
memory limit a buffered input spills to a temp file, so *buffered* and *spooled* are the same thing here:

| Codec | Format | buffered | spooled | streamed | first row, buffered | first row, streamed |
|---|---|---|---|---|---|---|
| gzip | NDJSON | 1,333 | 1,291 | 2,056 | 167 ms | 0.73 ms |
| gzip | CSV | 803 | 765 | 1,587 | 121 ms | 0.67 ms |
| zstd | NDJSON | 1,888 | 1,736 | 3,555 | 112 ms | 0.27 ms |
| zstd | CSV | 966 | 946 | 1,792 | 86 ms | 0.61 ms |

Streaming wins at this size for every format, CSV and TSV included. zstd decodes independent frames
concurrently when it is streamed, which is why its NDJSON number is so far ahead.

**CLI, 10,000,000 rows:**

| in → out | ns/row | B/op | allocs/op |
|---|---|---|---|
| json→json | 42.5 | 787,340,128 | 20,019,658 |
| json→parquet | 328.6 | 265,789,368 | 394,429 |
| json→csv | 347.0 | 232,791,864 | 40,244 |
| json→tsv | 346.9 | 232,791,992 | 40,242 |
| json→arrow | 297.7 | 972,717,872 | 622,241 |
| parquet→json | 205.3 | 1,038,436,800 | 20,563,724 |
| parquet→parquet | 152.7 | 536,912,568 | 936,866 |
| parquet→csv | 172.4 | 508,542,056 | 582,658 |
| parquet→tsv | 172.2 | 508,558,664 | 582,635 |
| parquet→arrow | 124.7 | 1,244,733,976 | 1,165,267 |
| csv→json | 200.2 | 1,020,899,920 | 30,020,742 |
| csv→parquet | 164.5 | 488,413,248 | 10,384,168 |
| csv→csv | 165.1 | 464,804,848 | 10,040,275 |
| csv→tsv | 165.5 | 464,804,784 | 10,040,275 |
| csv→arrow | 126.1 | 1,329,987,352 | 10,722,264 |
| tsv→json | 201.8 | 1,020,898,768 | 30,020,741 |
| tsv→parquet | 162.4 | 488,396,000 | 10,384,172 |
| tsv→csv | 163.2 | 464,805,296 | 10,040,279 |
| tsv→tsv | 162.6 | 464,806,144 | 10,040,280 |
| tsv→arrow | 125.8 | 1,329,987,688 | 10,722,264 |
| arrow→json | 210.8 | 1,176,539,160 | 30,290,738 |
| arrow→parquet | 161.6 | 662,825,296 | 10,667,040 |
| arrow→csv | 177.1 | 621,884,984 | 10,310,227 |
| arrow→tsv | 177.2 | 621,882,328 | 10,310,212 |
| arrow→arrow | 134.7 | 1,361,785,040 | 10,892,202 |

Compressed input through the CLI (1,000,000 rows): gzip→json 63 ms, gzip→parquet 339 ms, zstd→json
55 ms, zstd→parquet 336 ms. `stats` over the same rows takes 49 ms.

`objectio` against a 20 ms delay and a 4,000,000-row object (about 350 MB), a 4 MiB block with read-ahead reaches 536 MB/s against 11 MB/s for 256 KiB blocks
without it.


## Reading the comment on a pull request

The benchmark workflow runs the script above on the pull request's base and head, one after the other on the same
runner, and posts two tables: end-to-end (time per run) and micro (time and bytes per operation). A GitHub runner is
shared and has four cores, so:

- Read a change only when benchstat prints a percentage and a p-value below 0.05. `~` means no detectable difference.
- Rows with a wide interval (`± 100%` or more) are noise; the nanosecond-scale ones are the usual culprits.
- A benchmark with no counterpart on the base (a new or renamed one) shows no comparison until the next pull request.
- A change that moves many unrelated rows the same way is the runner, not the code. Rerun the job.

The comment is information, not a gate: nothing fails because a number moved.

## Renamed benchmarks

The names changed once, to tell whole-run benchmarks from micro ones and to give every benchmark an `<Area>_<Case>` name.
A benchstat comparison across the rename needs the names mapped.

| Old | New |
|---|---|
| `BenchmarkCompressedInput` | `BenchmarkE2E_CompressedInput` |
| `BenchmarkProcessFile_ParquetFormats` | `BenchmarkE2E_ParquetFormats` |
| `BenchmarkProcessFile_ParquetFormats_RowGroupSize` | `BenchmarkE2E_ParquetRowGroupSize` |
| `BenchmarkProcessFile_ParquetFormats_Workers` | `BenchmarkE2E_ParquetWorkers` |
| `BenchmarkStreamingEncoder_MemoryBoundedness` | `BenchmarkE2E_StreamingEncoderMemory` |
| `BenchmarkRunConvert`, `BenchmarkRunConvert_LargeScale` | `BenchmarkE2E_Convert` (`STREAMIO_BENCH_SCALE=large` for the second) |
| `BenchmarkRemote` | `BenchmarkE2E_Remote` |
| `BenchmarkProcessFile_NDJSON` | `BenchmarkProcess_NDJSON` |
| `BenchmarkNDJSONProcess`, `BenchmarkNDJSONProcessParallel` | `BenchmarkNDJSON_Process`, `BenchmarkNDJSON_ProcessParallel` |
| `BenchmarkMatch` | `BenchmarkExpr_Match` |

`STREAMIO_BENCH_ROWS` is gone; `STREAMIO_BENCH_SCALE` replaces it.
