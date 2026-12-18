# Reading remote objects (`rangeio`)

> **Experimental.** `rangeio` is the first public commitment to remote reads, and its API may change in
> a v0 release if building real adapters shows it needs to.

streamio's decoders read through an `io.ReaderAt` plus a size (`streamio.Source`). On a local file that
is cheap. Over a network, where each read is a range request, it is not: a decoder asks for thousands of
small reads from many goroutines. On a 1.5 GB Parquet file that was 22,305 requests and 31.9 s, against
2.1 s for the local file.

`rangeio.New` wraps anything that can fetch a byte range (the one-method `RangeReader`) in an
`io.ReaderAt` that makes few, large, shared requests:

```go
ra, err := rangeio.New(ctx, rangeio.Info{Name: "s3://bucket/key", Size: size, Version: etag}, rr)
if err != nil { ... }
defer ra.Close()
res, err := streamio.ProcessReaderAt(ctx, streamio.Source{Reader: ra, Size: ra.Size(), Name: "key.parquet"}, handler)
```

`rangeio` does not import `streamio` and has no cloud dependency. The adapters that implement
`RangeReader` for S3, GCS, Azure and HTTPS are in the separate `objectio` module ([objectio.md](objectio.md)).

## What it does

- **Blocks.** The object is split into fixed-size blocks (4 MiB by default), each fetched once and shared
  by every goroutine that needs it. An object smaller than a block is fetched with one request.
- **Cache.** A block being fetched or copied is never evicted; idle blocks leave least-recently-used
  first. The default is 32 MiB per worker (`WithWorkers`), or set `WithCacheBlocks` or `WithMemoryLimit`.
  The limits are soft while reads run: a read pins up to `WithReadAhead`+1 blocks, so many workers
  on a small cache can hold more than the limit until they finish.
- **Read-ahead.** After a stream has read two blocks in a row, the next two blocks are fetched in the
  background (`WithReadAhead`). Streams are told apart by where they left off, so interleaved workers
  each get their own read-ahead.
- **Retries.** Transport errors, short bodies, stalls and the statuses 408, 429 and 5xx are retried with
  jittered backoff and the server's `Retry-After`, within a per-reader budget. A missing, forbidden or
  replaced object is never retried. A request that receives no byte for 30 s is abandoned.
- **Short bodies are errors.** A truncated response is never turned into `io.EOF`.
- **Errors** unwrap to `ErrNotFound`, `ErrPermission`, `ErrVersionChanged` or `ErrRangeUnsupported`, and
  a `*RequestError` carries the range and status. `ValidateRange` checks an HTTP response against the
  range asked for.
- **Names.** A name given to `rangeio`, and every error it returns, is a display name such as
  `s3://bucket/key`. Query strings and user info are never part of one, because presigned URLs and SAS
  tokens carry their signature there; build names with `Redact`.

Separately, streamio itself now reports a source that ends before its declared size as
`source ended at byte N of M: unexpected EOF`, naming the source, instead of a malformed-row error.

## Measured

A local file served with 20 ms per request, 16 workers, defaults (`BenchmarkE2E_Remote`, one case per
process; loopback has no bandwidth limit, so these show request cost, not network speed):

| Case | Local | Remote | Requests | Fetched |
|---|---:|---:|---:|---:|
| Parquet 1.5 GB, all columns | 2.11 s | 2.41 s | 357 | 100.6% |
| Parquet, two columns (Timestamp, Body) | 0.20 s | 0.54 s | 232 | 65.4% |
| Parquet, one narrow column | - | 0.17 s | 66 | 18.6% |
| NDJSON 1.7 GB | 0.30 s | 0.63 s | 483 | 116% |

Two things the measurements fixed:

- **The cache must hold about a row group per worker.** The Parquet file has 64 row groups of about
  23 MiB, and a worker holds one. Below roughly 512 MiB of cache (16 workers) blocks are evicted and
  fetched again: 32 blocks of 8 MiB fetched 5,287% of the file. At or above it every block is fetched
  once, whatever the block size. A file with larger row groups needs a larger cache.
- **Read-ahead must not follow short runs.** Following every sequential read pulled in the columns a
  projection skips (99% of the file fetched for two columns). Requiring two blocks in a row keeps the
  benefit for NDJSON (0.63 s against 0.87 s without) and the projection saving.

NDJSON fetches slightly more than the file: the decoders read one buffer past each chunk's end (2.4%),
and read-ahead can prefetch past a chunk (the rest).

Not yet measured: memory use (the default cache is up to 512 MiB at 16 workers, and each block is copied
once more on its way to the decoder), CSV and TSV at scale, and any real object store.

## Running the benchmark

```bash
STREAMIO_BENCH_FILE=big.parquet STREAMIO_BENCH_LATENCY=20ms \
  go test -run '^$' -bench BenchmarkE2E_Remote -benchtime=1x ./rangeio
```

`STREAMIO_BENCH_LOCAL=1` reads the file directly, `STREAMIO_BENCH_COLUMNS=a,b` projects Parquet columns,
and `STREAMIO_BENCH_BLOCK`, `STREAMIO_BENCH_CACHE` and `STREAMIO_BENCH_READAHEAD` override the defaults.
