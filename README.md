# streamio

[![CI](https://github.com/AlexAslan/streamio/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/AlexAslan/streamio/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/AlexAslan/streamio.svg)](https://pkg.go.dev/github.com/AlexAslan/streamio)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A Go library and CLI for converting between NDJSON, Parquet, CSV, TSV, and Arrow IPC at scale, built
for pipelines that move large datasets between storage and processing systems rather than one-off
scripting. Any format can be read and written, decoding and dispatch run concurrently on a shared
worker pool, and when the input and output formats match, bytes are streamed straight through with
no decode step at all — reliably processing files far larger than available memory, fast.

## Use cases

- Bulk-loading columnar files into a datastore.
- Converting exported NDJSON logs into columnar formats for analytics.
- Reshaping CSV/TSV exports into a format a downstream system expects.
- Any pipeline where the bottleneck is decode/encode throughput on multi-gigabyte files, not
  one-time convenience.

## Install

Prebuilt CLI binaries for Linux and macOS (amd64/arm64) and Windows (amd64) are on the
[releases page](https://github.com/AlexAslan/streamio/releases). Download the archive for your
platform, extract it, and put the `streamio` binary on your `PATH`.

To build from source instead (the CLI is its own module, `github.com/AlexAslan/streamio/cmd/streamio`, tagged
`cmd/streamio/vX.Y.Z`):

```
go install github.com/AlexAslan/streamio/cmd/streamio@latest
```

That build includes Google Cloud Storage; the release binaries leave it out (see below).

`--in` can also be an object URL, `s3://`, `azblob://`, `https://` (or `gs://` in a build that includes it), read by
range without downloading it first: `streamio stats --in s3://bucket/logs/2026/part-0.parquet`. Credentials come
from the cloud's usual environment. `--endpoint`, `--region` and `--path-style` point it at an S3-compatible
service, `--anonymous` reads a public bucket, and `--header-env NAME=ENVVAR` sends an API key or token to an
`https://` object. These flags are refused for a local `--in`. The release binaries leave out Google Cloud Storage
(`gs://`); build with `go build` and no `objectio_no_gcs` tag to include it. See [docs/objectio.md](docs/objectio.md).

## Getting started

Convert a file (output format defaults to `json`; input format and compression are detected from
the file's contents, with the extension only breaking ties):

```
./streamio convert --in data.ndjson --out data.parquet --out-format parquet
```

Compressed inputs (gzip, zstd, bzip2, xz, LZ4, Snappy, Brotli) are decompressed transparently, and
an `--out` ending in `.gz`, `.zst`, `.xz`, `.lz4`, `.sz` or `.br` is compressed the same way. bzip2
is input-only, and Brotli (which has no magic number) is recognized by its `.br` extension:

```
./streamio convert --in data.csv.gz --out data.json.zst --csv-has-header
```

Profile a file in one pass: record count, how often each attribute is non-empty, and its most
frequent values:

```
./streamio stats --in data.parquet --top 5
./streamio stats --in data.csv --csv-has-header --columns country,plan --output json
```

`--out-format` accepts `json`, `parquet`, `csv`, `tsv`, or `arrow`. See `./streamio convert --help`
for every flag, including CSV/TSV delimiter and header options, batch/worker sizing, and
`--max-row-errors`.

Keep only matching records:

```
./streamio convert --in events.ndjson --out errors.ndjson \
    --where "level in ('ERROR', 'FATAL') and not trace_id is empty"
```

See [docs/where.md](docs/where.md) for the grammar and how empty and mistyped values are handled.

For many more worked examples (formats, detection, every compression codec, `stats`, bad rows, and the Go API), see [docs/examples.md](docs/examples.md).

Custom row filters, record transforms and record-level passes are available as an experimental
library API: see [docs/stages.md](docs/stages.md).

As a library:

```
go get github.com/AlexAslan/streamio
```

```go
import "github.com/AlexAslan/streamio"

result, err := streamio.ProcessFile(ctx, "data.parquet", handler,
    streamio.WithOutputFormat(streamio.FormatJSON),
)
```

See [Configuration](docs/configuration.md) for the full `streamio.Option` reference.

## Docs

- [How it works](docs/how-it-works.md) — the whole project with diagrams: paths, worker pool, column-wise `stats`, the counter.
- [Architecture](docs/architecture.md) — entry point, routing, and the decode/dispatch pool.
- [Formats](docs/formats.md) — NDJSON, Parquet, and Arrow IPC read/write routes.
- [`record`/`formatio`](docs/record.md) — the generic cross-format seam every format package implements.
- [Configuration](docs/configuration.md) — `streamio.Option` reference and non-file-path input.
- [Benchmarks](docs/benchmarks.md) — measured throughput and memory across every format pair.
- [Remote objects](docs/remote.md) — `rangeio`, an `io.ReaderAt` over byte-range fetches (experimental).
- [Object storage](docs/objectio.md) — `objectio`, opening `s3://`, `gs://`, `azblob://` and `https://` objects (experimental, separate module).
- [Package layout](docs/package-layout.md) — where everything lives.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Security issues: [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE). Release archives also include `THIRD_PARTY_NOTICES.md` with the licenses of
bundled dependencies.
