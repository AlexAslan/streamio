package streamio_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio"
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
	return compressWith(tb, codecs()["gzip"], equivalenceDatasets()[0].body)
}

func TestCompressedStream_TruncatedInputDeliversEarlierRowsThenFailsNamingTheObject(t *testing.T) {
	t.Parallel()

	data := gzipNDJSON(t)
	cut := data[:len(data)*6/10]

	var rows atomic.Int64
	_, err := streamio.ProcessReaderAt(context.Background(), sourceOf("logs/in.ndjson.gz", cut),
		func(context.Context, []byte) error { rows.Add(1); return nil }, streamOpts()...)

	require.Error(t, err)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	assert.Contains(t, err.Error(), "logs/in.ndjson", "the error names the object")
	assert.Positive(t, rows.Load(), "rows before the damage are delivered")
	assert.Less(t, rows.Load(), int64(2000))
}

func TestCompressedStream_CorruptInputFails(t *testing.T) {
	t.Parallel()

	data := bytes.Clone(gzipNDJSON(t))
	for i := len(data) / 2; i < len(data)/2+64; i++ {
		data[i] ^= 0xff
	}

	_, err := streamio.ProcessReaderAt(context.Background(), sourceOf("in.ndjson.gz", data),
		func(context.Context, []byte) error { return nil }, streamOpts()...)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "in.ndjson")
}

func TestCompressedStream_CancelStopsTheRead(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var rows atomic.Int64
	_, err := streamio.ProcessReaderAt(ctx, sourceOf("in.ndjson.gz", gzipNDJSON(t)),
		func(context.Context, []byte) error {
			if rows.Add(1) == 10 {
				cancel()
			}
			return nil
		}, streamOpts()...)

	require.ErrorIs(t, err, context.Canceled)
	assert.Less(t, rows.Load(), int64(2000))
}

func TestCompressedStream_TheSizeCapAppliesWhileStreaming(t *testing.T) {
	t.Parallel()

	_, err := streamio.ProcessReaderAt(context.Background(), sourceOf("in.ndjson.gz", gzipNDJSON(t)),
		func(context.Context, []byte) error { return nil }, streamOpts(streamio.WithMaxDecompressedSize(50_000))...)
	require.ErrorIs(t, err, streamio.ErrDecompressedTooLarge)
}

func TestCompressedStream_ParquetInsideGzipStillSpools(t *testing.T) {
	spoolDir := t.TempDir()
	t.Setenv("TMPDIR", spoolDir)

	raw, err := os.ReadFile("testdata/foreign_writer_lists_v1.parquet")
	require.NoError(t, err)
	data := compressWith(t, codecs()["gzip"], string(raw))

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
	data := compressWith(t, codecs()["gzip"], sb.String())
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
