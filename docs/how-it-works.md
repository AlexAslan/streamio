# How streamio works

A guided tour of the whole project: the three ways a file can be read, how the worker pool runs
them, and how `stats` (profiling) gets its speed. The diagrams use Mermaid, which GitHub renders
inline. For the reference material see [architecture.md](architecture.md),
[formats.md](formats.md) and [record.md](record.md).

## 1. The big picture

streamio reads a file, decodes it in parallel, and pushes the result to something: a handler that
receives documents (`ProcessFile`), a consumer that aggregates records (`ConsumeFile`), or a profile
(`ProfileFile`, which is what `streamio stats` uses).

```mermaid
flowchart LR
    F[(File<br/>NDJSON, CSV/TSV,<br/>Parquet, Arrow IPC)] --> D[Detect<br/>compression and format<br/>from the first 4 KiB]
    D --> R{Which path?}
    R -->|same format in and out| RAW[Raw passthrough]
    R -->|convert| REC[Record path<br/>decode to record.Record,<br/>then encode]
    R -->|stats and no filter| COL[Column path<br/>typed vectors]
    RAW --> H[(Handler<br/>or output file)]
    REC --> H
    COL --> P[(Profile)]
    REC -.->|stats with --where<br/>or a transform| P
```

| Path | Used for | What flows through it |
|---|---|---|
| **Raw passthrough** | NDJSON to NDJSON, Parquet to Parquet | Bytes (lines, row groups), never parsed into values |
| **Record path** | Every conversion, and `stats` when `--where` or a transform is set | `record.Record`: a tagged union, no `map[string]any` |
| **Column path** | `stats` on Parquet and Arrow | Typed column vectors, counted by raw value |

The record path is the only implementation of a conversion on purpose: one place to get it right.
`stats` is the one exception (see [section 5](#5-why-stats-is-different)), because it never renders
a document, only counts values.

## 2. The worker pool

Every path runs through the same fan-out/fan-in shape: workers claim independent units of work
(an NDJSON chunk, a Parquet row group, an Arrow record batch), decode them, and hand the result on.

```mermaid
flowchart TB
    subgraph Source
      Q[(Shared work queue<br/>atomic counter over<br/>chunks / row groups / batches)]
    end
    Q --> W1[Decode worker 1]
    Q --> W2[Decode worker 2]
    Q --> W3[Decode worker N]
    W1 --> S1[Per-worker consumer<br/>or encoder]
    W2 --> S2[Per-worker consumer<br/>or encoder]
    W3 --> S3[Per-worker consumer<br/>or encoder]
    S1 --> M[Merge or dispatch]
    S2 --> M
    S3 --> M
```

- **The unit of work caps parallelism.** A file with 3 row groups can't use 16 workers.
- **No locks on the hot path.** Each worker owns its decoder scratch and its consumer; only the
  work-queue counter is shared.
- **Conversion output is unordered** with more than one worker. `stats` has no order to keep, so it
  defaults to one worker per CPU.

### Compressed input

A compressed input is decompressed as the workers decode it, in one of two ways:

- **Up to 64 MiB decompressed, or Parquet and Arrow IPC (which need random access):** the result is kept in
  memory, or past the limit spooled to a temp file, and decoded as a file would be.
- **NDJSON, CSV and TSV past 64 MiB:** the decompressed stream is cut into row-aligned chunks, and each chunk goes
  to whichever worker is free. Nothing is written to disk, and the first rows arrive after a short read instead of
  after the whole object.

```mermaid
flowchart LR
    O[(Compressed object<br/>file or s3:// gs:// https://)] --> Z[Decompressor<br/>one stream]
    Z --> SP[Splitter<br/>cuts at a row boundary,<br/>outside quotes for CSV/TSV]
    SP -->|chunk| W1[Decode worker 1]
    SP -->|chunk| W2[Decode worker 2]
    SP -->|chunk| W3[Decode worker N]
    W1 --> M[Merge or dispatch]
    W2 --> M
    W3 --> M
```

The splitter is the one serial step. A worker that has finished its chunk reads and cuts the next one while the
others decode, and workers that are waiting give up as soon as the run is cancelled. Besides the first 64 MiB of the
decompressed data, which is held in memory while the stream starts, memory stays near `workers x chunk size` (4 MiB
by default, plus each worker's read buffer; the first chunks are smaller so the first rows are quick). A read that
is already blocked on a slow source is not interrupted, so cancelling waits for it to return.

Limits and failures:

- A row longer than 256 MiB fails instead of exhausting memory. A quote inside an unquoted CSV field (`5" pipe`) is a
  parse error for a file and for a stream; a stream looks for the end of that row first, so it can buffer up to this
  limit before it fails.
- If the stream is damaged, the rows decoded before it are delivered and the error names the object; with more than
  one worker, the chunks still in flight when the error is raised may not be.

## 3. The record path

```mermaid
sequenceDiagram
    participant Q as Work queue
    participant D as Decoder (per worker)
    participant S as Stages (filter, transform)
    participant E as Encoder or Consumer
    participant H as Handler
    loop until the queue is empty
        D->>Q: claim next unit
        D->>D: decode rows into reused record.Record buffers
        D->>S: batch of records
        S->>E: surviving records
        E->>H: documents (convert) or nothing (stats)
    end
```

Decoding only classifies values (`Kind` plus `Semantic`); it never pre-renders them. That is what
keeps the hot path allocation-free: a `record.Value` aliases the decoder's buffers and is valid
until the next decode call.

## 4. The column path (stats)

Parquet and Arrow are already stored by column, so building a record per row and tearing it apart
again is wasted work. The column path skips it.

```mermaid
flowchart LR
    subgraph Decoder["ColumnDecoder (Parquet or Arrow)"]
      PG[Row group or<br/>record batch] --> PR[Read only the<br/>selected columns]
      PR --> PV[Typed vector per column:<br/>Fixed 64-bit patterns,<br/>or Data + Offsets for bytes,<br/>optional Weights]
    end
    PV -->|ConsumeColumn| C[Collector<br/>one per worker]
    C --> T[(Counter per column<br/>raw keys)]
    T -->|at merge only| RN[Render keys to text<br/>same text as the record path]
    RN --> PF[(Profile)]
```

Three ideas make it cheap:

1. **Projection.** `--columns country` reads one column chunk, not the file.
2. **Dictionary pages are counted, not expanded.** A dictionary-encoded page with a million rows and
   50 distinct values becomes 50 keys with weights, instead of a million increments.
3. **Counting by raw value.** Integers, floats, booleans and dates are keyed by their 64-bit
   pattern. Text is produced only when per-worker counters merge, using the same classification as
   the record decoder, so both paths print identical values.

Anything the column path can't read (map or list columns, `--where`, a transform) falls back to the
record path automatically; the result is the same, only slower.

```mermaid
flowchart TD
    A[stats called] --> B{Filter or<br/>transform set?}
    B -->|yes| REC[Record path]
    B -->|no| C{Format has a<br/>column decoder?}
    C -->|no: CSV, TSV, NDJSON| REC
    C -->|Parquet, Arrow| D{Selected columns<br/>all flat and supported?}
    D -->|no| REC
    D -->|yes| COL[Column path]
```

CSV, TSV and NDJSON have no column decoder. Profiling showed decode is only 22 to 41 percent of
their time, so a transposing decoder would save a few percent and cost a new seam to maintain.

## 5. Why stats is different

| | Convert | Stats |
|---|---|---|
| Produces | Documents in another format | Counts |
| Needs values rendered | Yes, every one | Only the top few |
| Output order | Matters for single-file output | Irrelevant |
| Paths | One generic path | Column path with a record-path fallback |

The equivalence between the two stats paths is pinned by tests that profile the same file both ways
and compare every column (`TestProfileFile_ParquetColumnarMatchesRecords` and the Arrow versions).

## 6. The counter

Each column keeps a compact, pointer-free hash table (open addressing, parallel arrays, a key arena)
so the garbage collector has nothing to scan. It counts exactly until it holds `--max-distinct`
values, then switches to Space-Saving: evict the least-counted key and let the newcomer inherit its
count, so frequent values always survive and no count is under-reported.

```mermaid
stateDiagram-v2
    [*] --> Exact
    Exact --> Exact: key seen or new key<br/>(table below the limit)
    Exact --> Approximate: table reaches --max-distinct<br/>build the stream summary
    Approximate --> Approximate: key tracked: raise its count<br/>key new: evict the least-counted,<br/>newcomer inherits its count
```

In the approximate state, entries sit in a **stream summary**: buckets of equal count in count
order. Evicting the minimum and raising a count by one are constant time, where a heap spent a
logarithmic number of moves on each.

```mermaid
flowchart LR
    B1["bucket count=3<br/>(lowest, evicted first)"] --- B2["bucket count=4"] --- B3["bucket count=9"] --- B4["bucket count=120"]
    B1 --> E1((key a)) --> E2((key b))
    B2 --> E3((key c))
    B3 --> E4((key d))
    B4 --> E5((key HOT))
```

The memory budget (`--max-distinct`, default 100,000 per column) is shared across workers, with a
floor of 10,000 per worker. Approximate columns can therefore differ slightly between worker counts,
which is expected; their error bounds hold either way.

## 7. What this branch changed

```mermaid
flowchart LR
    A["Before<br/>1 worker, every column decoded,<br/>a record per row, map counters"] --> B["Projection<br/>--columns reads only<br/>the named column chunks"]
    B --> C["Compact counter<br/>pointer-free table,<br/>shared distinct budget"]
    C --> D["Parallel by default<br/>one worker per CPU"]
    D --> E["Column path<br/>Parquet then Arrow"]
    E --> F["Stream summary<br/>constant-time eviction"]
```

Measured on synthetic files on one machine (a 50M-row, 20-column, 2.65 GB Parquet file; 5M-row
files for the rest):

| Run | Before | After |
|---|---|---|
| Parquet 50M rows, default flags | 227 s, 285 MB | 3.1 s, 445 MB |
| Parquet 50M rows, `--columns country` | 39.5 s | about 0 s |
| Arrow 5M rows, 1 worker | 16.0 s | 3.7 s |
| CSV 5M rows, 1 worker | 11.9 s | 9.9 s |
| NDJSON 5M rows, 1 worker | 21.9 s | 19.9 s |

The 227 s baseline used one worker, so much of that gain is the new default. The column path itself
is about 3x on one worker.

## 8. Adding a format to the column path

```mermaid
flowchart LR
    I["Implement formatio.ColumnDecoder<br/>(NextUnit, Close)"] --> S["Optionally implement<br/>SplittableColumnDecoder<br/>(Split) for parallel reads"]
    S --> R["Register newColumnDecoder<br/>in formatSupportFor"]
    R --> T["Add an equivalence test:<br/>column result == record result"]
```

A decoder returns `formatio.ErrNotColumnar` for input it can't read by column, which sends the run
to the record path. Rendering is supplied by the decoder (`formatio.Renderer`), so the profile
package never needs to know a format's types.
