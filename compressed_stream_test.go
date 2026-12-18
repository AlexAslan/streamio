package streamio_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/internal/benchdata"
	"github.com/AlexAslan/streamio/internal/options"
	"github.com/AlexAslan/streamio/rangeio"
)

// streamOpts reads a compressed input through the streamed path with one worker and a small read buffer.
func streamOpts(extra ...streamio.Option) []streamio.Option {
	return append([]streamio.Option{
		streamio.WithParallelWorkers(1),
		streamio.WithReadBufferSize(4 << 10),
		options.WithDecompressMemoryLimit(smallMemoryLimit),
	}, extra...)
}

func gzipNDJSON(tb testing.TB) []byte {
	tb.Helper()
	return benchdata.Compress(tb, benchdata.Codecs()["gzip"], equivalenceDatasets()[0].body)
}

func TestCompressedStream_TruncatedInputDeliversEarlierRowsThenFailsNamingTheObject(t *testing.T) {
	t.Parallel()

	for _, workers := range []int{1, 4} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			t.Parallel()
			data := gzipNDJSON(t)
			cut := data[:len(data)*6/10]

			var rows atomic.Int64
			_, err := streamio.ProcessReaderAt(context.Background(), sourceOf("logs/in.ndjson.gz", cut),
				func(context.Context, []byte) error { rows.Add(1); return nil },
				streamOpts(streamio.WithParallelWorkers(workers))...)

			require.Error(t, err)
			require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			assert.Contains(t, err.Error(), "logs/in.ndjson", "the error names the object")
			if workers == 1 {
				// With more workers the failure cancels the ones still decoding earlier chunks, so how many rows
				// arrive first is not fixed; with one worker every row before the damage does.
				assert.Positive(t, rows.Load(), "rows before the damage are delivered")
			}
			assert.Less(t, rows.Load(), int64(2000))
		})
	}
}

func TestCompressedStream_CorruptInputFails(t *testing.T) {
	t.Parallel()

	for _, workers := range []int{1, 4} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			t.Parallel()
			data := bytes.Clone(gzipNDJSON(t))
			for i := len(data) / 2; i < len(data)/2+64; i++ {
				data[i] ^= 0xff
			}

			_, err := streamio.ProcessReaderAt(context.Background(), sourceOf("in.ndjson.gz", data),
				func(context.Context, []byte) error { return nil }, streamOpts(streamio.WithParallelWorkers(workers))...)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "in.ndjson")
		})
	}
}

func TestCompressedStream_CancelStopsTheRead(t *testing.T) {
	t.Parallel()

	// Enough rows for many chunks, so there is still work left when the cancel lands.
	const total = 300_000
	var body strings.Builder
	for i := range total {
		fmt.Fprintf(&body, "{\"id\":%d,\"name\":\"user-%d\"}\n", i, i)
	}
	data := benchdata.Compress(t, benchdata.Codecs()["gzip"], body.String())

	for _, workers := range []int{1, 4} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var rows atomic.Int64
			_, err := streamio.ProcessReaderAt(ctx, sourceOf("in.ndjson.gz", data),
				func(context.Context, []byte) error {
					if rows.Add(1) == 10 {
						cancel()
					}
					return nil
				}, streamOpts(streamio.WithParallelWorkers(workers))...)

			require.ErrorIs(t, err, context.Canceled)
			assert.Less(t, rows.Load(), int64(total))
		})
	}
}

func TestCompressedStream_TheSizeCapAppliesWhileStreaming(t *testing.T) {
	t.Parallel()

	for _, workers := range []int{1, 4} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			t.Parallel()
			_, err := streamio.ProcessReaderAt(context.Background(), sourceOf("in.ndjson.gz", gzipNDJSON(t)),
				func(context.Context, []byte) error { return nil },
				streamOpts(streamio.WithParallelWorkers(workers), streamio.WithMaxDecompressedSize(50_000))...)
			require.ErrorIs(t, err, streamio.ErrDecompressedTooLarge)
		})
	}
}

func TestCompressedStream_ParquetInsideGzipStillSpools(t *testing.T) {
	spoolDir := t.TempDir()
	t.Setenv("TMPDIR", spoolDir)

	raw, err := os.ReadFile("testdata/foreign_writer_lists_v1.parquet")
	require.NoError(t, err)
	data := benchdata.Compress(t, benchdata.Codecs()["gzip"], string(raw))

	seen, rows := spoolFiles(t, spoolDir, sourceOf("in.parquet.gz", data),
		options.WithDecompressMemoryLimit(smallMemoryLimit))
	assert.Equal(t, 1, seen, "Parquet needs random access, so it is spooled")
	assert.Positive(t, rows)
}

// rangeBytes serves ranges of data and counts what it was asked for, as an object store would.
type rangeBytes struct {
	data []byte
}

func (r rangeBytes) ReadRange(_ context.Context, off, length int64) (io.ReadCloser, error) {
	end := min(off+length, int64(len(r.data)))
	return io.NopCloser(bytes.NewReader(r.data[off:end])), nil
}

// TestCompressedStream_ARemoteObjectDeliversRowsBeforeItIsFullyFetched is the point of streaming: the first rows
// arrive after a few blocks, the object is fetched about once, and nothing is spooled.
func TestCompressedStream_ARemoteObjectDeliversRowsBeforeItIsFullyFetched(t *testing.T) {
	spoolDir := t.TempDir()
	t.Setenv("TMPDIR", spoolDir)

	// Random text compresses poorly, so the object spans many blocks.
	rng := rand.New(rand.NewPCG(1, 2))
	var sb strings.Builder
	for i := range 120_000 {
		fmt.Fprintf(&sb, "{\"id\":%d,\"payload\":\"%016x%016x%016x%016x\"}\n",
			i, rng.Uint64(), rng.Uint64(), rng.Uint64(), rng.Uint64())
	}
	data := benchdata.Compress(t, benchdata.Codecs()["gzip"], sb.String())
	const block = 64 << 10
	require.Greater(t, len(data), 40*block, "the object must span many blocks")

	info := rangeio.Info{Name: "s3://bucket/logs/part-0.ndjson.gz", Size: int64(len(data)), Version: "v1"}
	ra, err := rangeio.New(t.Context(), info, rangeBytes{data}, rangeio.WithBlockSize(block))
	require.NoError(t, err)
	t.Cleanup(func() { _ = ra.Close() })

	var (
		rows         int
		fetchedAtOne int64
		spoolAtOne   int
	)
	_, err = streamio.ProcessReaderAt(t.Context(),
		streamio.Source{Reader: ra, Size: info.Size, Name: info.Name},
		func(context.Context, []byte) error {
			if rows == 0 {
				fetchedAtOne = ra.Stats().Bytes
				entries, _ := os.ReadDir(spoolDir)
				spoolAtOne = len(entries)
			}
			rows++
			return nil
		}, streamOpts(streamio.WithReadBufferSize(32<<10))...)
	require.NoError(t, err)

	assert.Equal(t, 120_000, rows)
	assert.Less(t, fetchedAtOne, info.Size/4, "the first row arrives after a fraction of the object")
	assert.Zero(t, spoolAtOne, "nothing is spooled")

	stats := ra.Stats()
	t.Logf("first row after %d of %d bytes fetched; %d requests in all (%d retries)",
		fetchedAtOne, info.Size, stats.Requests, stats.Retries)
	blocks := (info.Size + block - 1) / block
	assert.LessOrEqual(t, stats.Requests, blocks+2, "each block is fetched about once")
	assert.Zero(t, stats.Retries)
}

// streamedLines runs ProcessReaderAt and returns every delivered document's bytes, sorted.
func streamedLines(tb testing.TB, src streamio.Source, opts ...streamio.Option) []string {
	tb.Helper()
	var (
		mu  sync.Mutex
		got []string
	)
	_, err := streamio.ProcessReaderAt(context.Background(), src, func(_ context.Context, doc []byte) error {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, string(doc))
		return nil
	}, opts...)
	require.NoError(tb, err)
	sort.Strings(got)
	return got
}

// TestCompressedStream_RawPassthroughEqualsPlain pins the raw path (the input format is also the output format),
// which copies rows instead of decoding them, across tiny chunks and several workers.
func TestCompressedStream_RawPassthroughEqualsPlain(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		file string
		body string
		out  streamio.Format
		opts []streamio.Option
	}{
		{"ndjson", "in.ndjson", equivalenceDatasets()[0].body, streamio.FormatJSON, nil},
		{
			"csv", "in.csv", equivalenceDatasets()[2].body, streamio.FormatCSV,
			[]streamio.Option{streamio.WithCSVHasHeader(false)},
		},
	}
	for _, tc := range cases {
		plain := streamedLines(t, sourceOf(tc.file, []byte(tc.body)),
			append([]streamio.Option{streamio.WithOutputFormat(tc.out)}, tc.opts...)...)
		require.Len(t, plain, 2000, tc.name)

		data := benchdata.Compress(t, benchdata.Codecs()["gzip"], tc.body)
		for _, workers := range []int{1, 4, 16} {
			for _, chunk := range []int{1 << 10, 7 << 10, 1 << 20} {
				opts := append([]streamio.Option{
					streamio.WithOutputFormat(tc.out), streamio.WithParallelWorkers(workers),
					streamio.WithChunkSize(chunk), options.WithDecompressMemoryLimit(smallMemoryLimit),
				}, tc.opts...)
				got := streamedLines(t, sourceOf(tc.file+".gz", data), opts...)
				assert.Equal(t, plain, got, "%s workers=%d chunk=%d", tc.name, workers, chunk)
			}
		}
	}
}

// TestCompressedStream_EveryChunkSizeAndWorkerCountGivesTheSameRows sweeps chunk sizes small enough to cut inside
// quoted newlines, with parallel workers, which a chunked scan of a file could not do safely.
func TestCompressedStream_EveryChunkSizeAndWorkerCountGivesTheSameRows(t *testing.T) {
	t.Parallel()

	for _, ds := range equivalenceDatasets() {
		data := benchdata.Compress(t, benchdata.Codecs()["gzip"], ds.body)
		plain := documentsOf(t, sourceOf(ds.file, []byte(ds.body)), ds.opts...)
		for _, workers := range []int{1, 3, 8} {
			for _, chunk := range []int{1, 64, 1000, 9000} {
				opts := append([]streamio.Option{
					streamio.WithParallelWorkers(workers), streamio.WithChunkSize(chunk),
					options.WithDecompressMemoryLimit(smallMemoryLimit),
				}, ds.opts...)
				got := documentsOf(t, sourceOf(ds.file+".gz", data), opts...)
				require.Equal(t, plain, got, "%s workers=%d chunk=%d", ds.name, workers, chunk)
			}
		}
	}
}

// TestCompressedStream_AStrayQuoteIsAnErrorStreamedAndPlain pins that a quote inside an unquoted field is reported
// as a parse error whether the input is a plain file or a stream, never read as different rows.
func TestCompressedStream_AStrayQuoteIsAnErrorStreamedAndPlain(t *testing.T) {
	t.Parallel()

	body := "id,size\n1,plain\n2,5\" pipe\n" + strings.Repeat("3,plain\n", 3000)
	run := func(src streamio.Source, extra ...streamio.Option) error {
		_, err := streamio.ProcessReaderAt(context.Background(), src,
			func(context.Context, []byte) error { return nil },
			append([]streamio.Option{streamio.WithCSVHasHeader(true)}, extra...)...)
		return err
	}

	require.Error(t, run(sourceOf("in.csv", []byte(body))))
	for _, workers := range []int{1, 4} {
		err := run(sourceOf("in.csv.gz", benchdata.Compress(t, benchdata.Codecs()["gzip"], body)),
			streamio.WithParallelWorkers(workers), streamio.WithChunkSize(512),
			options.WithDecompressMemoryLimit(smallMemoryLimit))
		require.Error(t, err, "workers=%d", workers)
	}
}

// TestCompressedStream_ASmallDamagedInputIsStreamedToo pins that a text input is streamed whatever its size, so a
// small damaged file delivers the rows before the damage and then fails, as a large one does.
func TestCompressedStream_ASmallDamagedInputIsStreamedToo(t *testing.T) {
	t.Parallel()

	data := gzipNDJSON(t)
	var rows atomic.Int64
	_, err := streamio.ProcessReaderAt(context.Background(), sourceOf("small.ndjson.gz", data[:len(data)*6/10]),
		func(context.Context, []byte) error { rows.Add(1); return nil },
		streamio.WithParallelWorkers(1)) // the default memory limit: this input is far below it

	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	assert.Contains(t, err.Error(), "small.ndjson")
	assert.Positive(t, rows.Load())
}
