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

## URLs

| Form | Object |
|---|---|
| `s3://bucket/key` | Amazon S3 or an S3-compatible service |
| `gs://bucket/key` | Google Cloud Storage |
| `azblob://account/container/key` | Azure Blob Storage |
| `https://host/path` | any server that supports byte ranges, including presigned URLs |

`http://` is refused unless you pass `WithAllowInsecure`. The module keeps its own module path, so add it
with `go get github.com/AlexAslan/streamio/objectio`; the core module does not depend on it.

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
- **HTTPS:** none. Use a presigned URL; its query string is used for the request and never shown.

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
| `WithMaxKeys(n)` | cap on objects `List` holds (default 100,000) |

An endpoint with user info, a query or a fragment is rejected, because the SDKs would repeat it in
their errors. For Azure with an emulator, the endpoint includes the account, for example
`http://localhost:4577/devstoreaccount1`.

## Listing

```go
entries, err := objectio.List(ctx, "s3://bucket/logs/2026/*/part-*.parquet")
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

A new store is a type with `Scheme`, `Open` and `List` (the `objectio.Provider` interface); `Open` returns
a `rangeio.RangeReader` and the object's `rangeio.Info`, and `objectio` builds the cached reader around it.
The `objectio/providerkit` package has what the built-in providers share (the transport, the retry loop, error
cleaning and the listing matcher), so a provider in another module can use it too. Two providers for one scheme
are refused.

## Limits

- The probe at open and a whole `List` are retried up to three times on a network failure, a timeout, a
  throttle or a 5xx, with a short growing pause; a missing or forbidden object is not retried. The SDKs' own
  retries are off so that attempts are not multiplied, and reads are retried by `rangeio`.
- A compressed object is read whole and spooled, as a local compressed file is.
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
