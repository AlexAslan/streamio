# Reading from object storage (`objectio`)

> **Experimental.** `objectio` is a separate Go module (`github.com/AlexAslan/streamio/objectio`) and its
> API may change in a v0 release. It has been tested against fakes and the floci emulators, not yet
> against real S3, GCS or Azure, so request counts and speed on a real network are unmeasured.

`objectio` opens an object by URL and returns it as an `io.ReaderAt` that makes few, large requests
(see [remote.md](remote.md) for how, and for the measured costs):

```go
import (
    "github.com/AlexAslan/streamio/objectio"
    "github.com/AlexAslan/streamio/objectio/providers/aws"
)

obj, err := objectio.Open(ctx, "s3://bucket/logs/2026/12/part-0.parquet",
    objectio.WithProviders(aws.New()))
if err != nil { ... }
defer obj.Close()
res, err := streamio.ProcessReaderAt(ctx, obj.Source(), handler)
```

`ctx` bounds every read until `Close`. Only `https://` is built in; every other scheme needs the provider
that serves it (see [Providers](#providers)). `obj.Info()` gives the display name, size and version, and the
`Object` is a `*rangeio.ReaderAt`, so `Stats()` reports requests, bytes fetched and retries.

## How it works

### The big picture

A decoder asks for bytes with `ReadAt`. `rangeio` answers from its block cache and goes to the store only
for blocks it does not have. The store is reached through the built-in `https://` reader or a provider you passed in.

```mermaid
flowchart LR
    subgraph app["Your program"]
        H[Handler or output]
        D["streamio decoders<br/>(many workers)"]
    end
    D -- "ReadAt(p, off)" --> RA
    subgraph oio["objectio"]
        O["Open / List<br/>pick a reader by URL scheme"]
        RA["rangeio.ReaderAt<br/>4 MiB blocks, shared cache,<br/>read-ahead, retries"]
        HTTPS["https reader<br/>(built in)"]
        subgraph prov["objectio/providers (you pass the ones you want)"]
            AWS["aws<br/>s3://"]
            GCP["gcp<br/>gs://"]
            AZ["azure<br/>azblob://"]
        end
    end
    O --> RA
    RA -- "ReadRange(off, length)" --> HTTPS
    RA -- "ReadRange(off, length)" --> AWS
    RA -- "ReadRange(off, length)" --> GCP
    RA -- "ReadRange(off, length)" --> AZ
    HTTPS --> W[("Any server with<br/>byte ranges, or a<br/>presigned URL")]
    AWS --> S3[(S3 or an<br/>S3-compatible service)]
    GCP --> GS[(Google Cloud Storage)]
    AZ --> AB[(Azure Blob Storage)]
    D --> H
```

### Opening an object

`Open` learns the object's size and version with one small request, then builds the cached reader. Every
later read is pinned to that version.

```mermaid
sequenceDiagram
    participant C as Your code
    participant O as objectio.Open
    participant P as Provider or https reader
    participant S as Object store
    participant R as rangeio

    C->>O: Open(ctx, "s3://bucket/key", WithProviders(aws.New()))
    O->>O: parse the URL, find the reader for its scheme
    alt no provider for the scheme
        O-->>C: ErrUnsupportedScheme
    end
    O->>P: Open(url, settings)
    loop up to 3 tries on a network error, timeout, 429 or 5xx
        P->>S: probe: size and version (HEAD, attributes, or a 1-byte range)
        S-->>P: size + ETag or generation
    end
    P-->>O: Opened{ reader, name, size, version, close }
    O->>R: New(info, reader, workers, block size, ...)
    R-->>O: ReaderAt
    O-->>C: *Object (ReadAt, Info, Source, Stats, Close)
```

### Reading

Many workers read at once. Blocks are fetched once and shared; a request that fails is retried; an object
that was replaced stops the read instead of mixing old and new bytes.

```mermaid
sequenceDiagram
    participant W as Decoder worker
    participant R as rangeio cache
    participant P as Provider
    participant S as Object store

    W->>R: ReadAt(p, off)
    alt block already cached
        R-->>W: copy from the cache
    else another worker is fetching it
        R-->>W: wait for that fetch, then copy
    else not cached
        R->>P: ReadRange(block offset, 4 MiB)
        P->>S: GET range + the version (If-Match or generation)
        alt 200/206 with the right Content-Range
            S-->>P: bytes
            P-->>R: bytes
            R-->>W: copy from the new block
            R-)S: read-ahead: the next 2 blocks, after 2 blocks in a row
        else 429, 408, 5xx, dropped connection, short body, no byte for 30 s
            R->>R: wait (jittered backoff, Retry-After) and try again
        else object replaced (412, or the generation is gone)
            R-->>W: ErrVersionChanged, never retried
        else not found or forbidden
            R-->>W: ErrNotFound or ErrPermission, never retried
        end
    end
```

### What can go wrong, and what you get

```mermaid
flowchart TD
    E{Something fails} --> A{What}
    A -->|"network error, 408, 429, 5xx,<br/>short body, stalled request"| RT["Retried with backoff<br/>(reads: rangeio, up to its retry budget;<br/>open and List: 3 tries)"]
    A -->|"404"| NF["ErrNotFound"]
    A -->|"401 / 403"| PE["ErrPermission"]
    A -->|"412, or the pinned<br/>generation is gone"| VC["ErrVersionChanged:<br/>the object was replaced after Open"]
    A -->|"server ignores Range"| RU["ErrRangeUnsupported"]
    A -->|"http:// URL, endpoint or redirect<br/>without WithAllowInsecure"| IN["ErrInsecure"]
    A -->|"bad certificate, unknown host"| NR["Fails at once (not retried)"]
    RT -->|"budget used up"| F["The last error, with the redacted name"]
```

## URLs

| Form | Object |
|---|---|
| `s3://bucket/key` | Amazon S3 or an S3-compatible service |
| `gs://bucket/key` | Google Cloud Storage |
| `azblob://account/container/key` | Azure Blob Storage |
| `https://host/path` | any server that supports byte ranges, including presigned URLs |

`http://` is refused unless you pass `WithAllowInsecure`. The module keeps its own module path, so add it
with `go get github.com/AlexAslan/streamio/objectio`; the core module does not depend on it.

## Which one should I use?

An `https://` URL is enough for one known object. A provider is for patterns, new files and identity-based
credentials.

```mermaid
flowchart TD
    Q1{"One known object<br/>(or a few explicit ones)?"}
    Q1 -- yes --> Q2{"Can you get a URL for it<br/>(public, presigned, SAS)<br/>that lasts long enough?"}
    Q2 -- yes --> HTTPS["Use https://<br/>no provider, no cloud SDK"]
    Q2 -- no --> PROV
    Q1 -- "no: a pattern like logs/*.parquet,<br/>or files that keep arriving" --> PROV
    PROV["Use a provider<br/>(s3://, gs://, azblob://)<br/>List finds the objects;<br/>credentials come from the environment"]
    PROV --> Q3{"Public bucket<br/>and no credentials?"}
    Q3 -- yes --> ANON["Add WithAnonymous"]
    Q3 -- no --> Q4{"S3-compatible service<br/>or an emulator?"}
    Q4 -- yes --> EP["Add WithEndpoint (+ WithPathStyle)"]
    Q4 -- no --> DONE[Done]
```

## Credentials

`objectio` never takes a secret as an argument, and none is ever put in an error or a name.

- **S3:** the AWS SDK's default chain: environment variables, shared config, SSO, IRSA, instance roles.
- **GCS:** Application Default Credentials: `GOOGLE_APPLICATION_CREDENTIALS`, workload identity, or the
  metadata server.
- **Azure:** `AZURE_STORAGE_KEY` (a shared key for the account in the URL) if set, otherwise the Azure
  default credential chain: environment, workload identity, managed identity, or the `az` login. With none
  of these configured the chain can take a few seconds to give up, so set `AZURE_STORAGE_KEY` or use
  `WithAnonymous` for a public container.
- **Public buckets:** `WithAnonymous()` sends no credentials, so a public bucket, container or object is read
  with none configured.
- **HTTPS:** none by default. Use a presigned URL (its query string is used for the request and never shown), or
  send a header such as an API key or bearer token with `WithHeader`.

Where each store's credentials come from:

```mermaid
flowchart TD
    A{WithAnonymous?} -- yes --> N["No credentials sent<br/>(s3, gs and azblob)"]
    A -- no --> K{Which scheme}
    K -- "s3://" --> S1["AWS default chain:<br/>env vars, shared config, SSO,<br/>IRSA (Kubernetes), instance role"]
    K -- "gs://" --> G1["Application Default Credentials:<br/>GOOGLE_APPLICATION_CREDENTIALS,<br/>workload identity, metadata server"]
    K -- "azblob://" --> Z0{"AZURE_STORAGE_KEY set?"}
    Z0 -- yes --> Z1["Shared key for the account in the URL"]
    Z0 -- no --> Z2["Azure default chain:<br/>environment, workload identity,<br/>managed identity, az login"]
    K -- "https://" --> H1["None by default:<br/>the URL itself (presigned, SAS)"]
```


## Options

| Option | Effect |
|---|---|
| `WithWorkers(n)` | how many goroutines read at once; sizes the connection pool and the cache |
| `WithReaderOptions(...)` | `rangeio` options such as `WithBlockSize` or `WithMaxRetries` |
| `WithEndpoint(url)` | S3-compatible service, GCS or Azure emulator, or a private endpoint |
| `WithPathStyle()` | S3 addressing `host/bucket/key`, which most S3-compatible services need |
| `WithRegion(r)` | S3 region, overriding the environment |
| `WithTLSConfig(cfg)` | trust a private certificate authority |
| `WithAllowInsecure()` | allow `http://` URLs, endpoints and redirects, including `AWS_ENDPOINT_URL` and `STORAGE_EMULATOR_HOST` from the environment |
| `WithAnonymous()` | read public objects without credentials (s3, gs and azblob) |
| `WithProviders(...)` | the stores to read from, from `objectio/providers` |
| `WithHeader(name, value)` | send a header with every request to an `https://` object |
| `WithMaxKeys(n)` | cap on objects `List` holds (default 100,000) |

An endpoint with user info, a query or a fragment is rejected, because the SDKs would repeat it in
their errors. For Azure with an emulator, the endpoint includes the account, for example
`http://localhost:4577/devstoreaccount1`.

## Listing

```go
entries, err := objectio.List(ctx, "s3://bucket/logs/2026/*/part-*.parquet")
```

How `List` turns a pattern into objects:

```mermaid
flowchart LR
    P["Pattern<br/>s3://bucket/logs/2026/*/part-*.parquet"] --> L["Literal prefix:<br/>everything before the first * ? or [<br/>logs/2026/"]
    L --> PG["Provider lists every key<br/>under the prefix, page by page<br/>(retried up to 3 times)"]
    PG --> F1{"Key ends in /?"}
    F1 -- "yes (a folder marker)" --> SK[skip]
    F1 -- no --> F2{"Matches the whole pattern?<br/>(* stays inside one path segment)"}
    F2 -- no --> SK
    F2 -- yes --> CAP{"More than WithMaxKeys<br/>(default 100,000)?"}
    CAP -- yes --> ERR[ErrTooManyKeys]
    CAP -- no --> OUT["Entry: Name, URL, Size,<br/>Version, ModTime"]
```


`List` asks the provider for the keys under the literal prefix before the first `*`, `?` or `[`, follows
every page, skips `dir/` marker keys and keeps keys matching the whole pattern. `*` stays within one
`/`-separated segment and there is no `**`. An `Entry` has the key (not a URL), size, version and
modified time. More matches than `WithMaxKeys` is `ErrTooManyKeys`; `https://` has no listing
(`ErrListUnsupported`).

A listing costs requests in proportion to the keys under the prefix, not to the matches, so a narrow
prefix matters on a large bucket.

## Errors

Errors unwrap to the `rangeio` sentinels, so callers do not depend on a provider:

- `rangeio.ErrNotFound`, `ErrPermission` and `ErrVersionChanged` are never retried.
- `ErrVersionChanged` means the object was replaced after it was opened. Every read is pinned to the
  version seen at open (`If-Match` with the ETag for S3, Azure and HTTPS; the generation for GCS), so a
  replaced object fails instead of mixing old and new bytes. A weak ETag cannot be pinned, and an
  object with one is read unpinned.
- `ErrUnsupportedScheme` (no provider for the scheme), `ErrInsecure` and `ErrListUnsupported` come from `objectio` itself.

## Providers

Each store is its own package, and you pass the ones you want to `Open` and `List`. A program links only the
SDKs of the providers it imports, so leaving one out leaves its SDK out of the binary:

| Package | Scheme | Adds to a standalone program |
|---|---|---:|
| `objectio/providers/aws` | `s3://` | 7.0 MB |
| `objectio/providers/azure` | `azblob://` | 3.6 MB |
| `objectio/providers/gcp` | `gs://` | 31.7 MB |

```go
objectio.Open(ctx, url, objectio.WithProviders(aws.New(), azure.New()))
```

A scheme with no provider fails with `objectio.ErrUnsupportedScheme`; `https://` is always there. There is
no registry and no `init`: the providers a call can use are exactly the ones it was given. A stripped
program that only calls `Open` and `List` is 49.7 MB with everything, 18.0 MB without GCS and 10.8 MB
without any cloud provider. Savings overlap (shared Google, gRPC and HTTP packages), so they do not add
up. In the receiver's collector (stripped, 65.1 MB without objects) every provider adds 23.7 MB, leaving
out GCS adds 6.1 MB, and with GCS and Azure out 3.7 MB.

What each provider asks its store:

| | Probe at open | Read one block | Pins the version with | List |
|---|---|---|---|---|
| `https://` | `GET` with `Range: bytes=0-0` (works on presigned URLs, unlike `HEAD`) | `GET` with `Range` | `If-Match` and the ETag (a weak ETag is not pinned) | not supported |
| `s3://` (`aws`) | `HeadObject` | `GetObject` with `Range` | `IfMatch` and the ETag | `ListObjectsV2`, paginated |
| `gs://` (`gcp`) | object attributes | range reader on one generation | the generation number | object iterator with a prefix |
| `azblob://` (`azure`) | blob properties | `DownloadStream` with a range | `IfMatch` and the ETag | flat blob pager with a prefix |

A new store is a type with `Scheme`, `Open` and `List` (the `objectio.Provider` interface); `Open` returns
a `rangeio.RangeReader` and the object's `rangeio.Info`, and `objectio` builds the cached reader around it.
The `objectio/providerkit` package has what the built-in providers share (the transport, the retry loop, error
cleaning and the listing matcher), so a provider in another module can use it too. Two providers for one scheme
are refused.

## Limits

- The probe at open and a whole `List` are retried up to three times on a network failure, a timeout, a
  throttle or a 5xx, with a short growing pause; a missing or forbidden object is not retried. The SDKs' own
  retries are off so that attempts are not multiplied, and reads are retried by `rangeio`.
- A compressed NDJSON, CSV or TSV object is decompressed as it is fetched: the first rows arrive after a few
  blocks, each block is fetched about once, and no temp file is written. A compressed Parquet or Arrow object
  needs random access, so it is decompressed into memory, or past 64 MiB to a temp file, first.
- For real GCS the SDK owns its HTTP connections, and idle ones close on their own after about 90 s.
- The memory the cache can hold (32 MiB per worker by default) is described in [remote.md](remote.md).

## Testing against emulators

The integration tests run against the [floci](https://github.com/floci) emulators and are skipped
unless an endpoint is set:

```bash
docker run -d -p 4566:4566 floci/floci                     # FLOCI_S3_ENDPOINT=http://localhost:4566
docker run -d -p 4588:4588 floci/floci-gcp                 # FLOCI_GCS_ENDPOINT=http://localhost:4588/storage/v1/
docker run -d -p 4577:4577 floci/floci-az                  # FLOCI_AZ_ENDPOINT=http://localhost:4577/devstoreaccount1
make objectio-integration
```

CI runs the same tests against images pinned by digest. The emulators accepted ranged reads, version
conditions and prefix listing in every case we tried, but they are young and are not a substitute for a
run against the real services.

## In the CLI

`streamio convert` and `streamio stats` accept an object URL for `--in`, with `--endpoint`, `--region`,
`--path-style` and `--allow-insecure` for S3-compatible services and emulators, `--anonymous` for public
buckets, and `--header-env NAME=ENVVAR` (repeatable) to send a header to an `https://` object, with the value read
from an environment variable so it is never on the command line. These flags are refused for a local `--in`.

The format is sniffed from the object, and the read reuses what that fetched: a small object costs two requests in
all (the probe and one block). Messages show the object by its redacted name, so a presigned URL's signature never
appears. The release binary is built with `objectio_no_gcs`, so `gs://` needs a build without that tag.

## Headers on https

`WithHeader` adds a header to the probe and to every read of an `https://` object, for a server that wants an
API key or `Authorization`. The cloud providers ignore it, and an `http://` object with a header is refused
(`ErrInsecure`), because the credential would cross the network in the clear.

- **Redirects:** a header is dropped when a redirect changes the scheme, host or port, so a credential is never
  sent to a different server or downgraded to http.
- **Reserved names:** `Range`, `If-Match`, `Host`, `Accept-Encoding`, `Content-Encoding`, `User-Agent` and the connection and
  length headers belong to `objectio` and are refused.
- **Checking:** `CheckHeader(name, value)` runs the same validation without opening anything.
- **Secrets:** a header's value is never put in an error or a name, and a value with a control character is
  refused without being quoted.
