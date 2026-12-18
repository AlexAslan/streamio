package streamio_test

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"slices"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/internal/benchdata"
	"github.com/AlexAslan/streamio/internal/options"
)

// compressedRows is how many rows each compressed benchmark input holds.
func compressedRows() int { return benchdata.Pick(20_000, 100_000, 2_000_000) }

// compressedCodecs returns the codec names to benchmark: all of them, except at large scale, where the slow ones would
// take minutes to build and only gzip and zstd say anything new about large inputs.
func compressedCodecs() []string {
	names := make([]string, 0, len(benchdata.Codecs()))
	for name := range benchdata.Codecs() {
		names = append(names, name)
	}
	sort.Strings(names)
	if benchdata.Current() == benchdata.Large {
		names = slices.DeleteFunc(names, func(n string) bool { return n != "gzip" && n != "zstd" })
	}
	return names
}

// spoolLimit is a memory limit small enough that every benchmark input spools to a temp file.
const spoolLimit = 1 << 20

// compressedMode is one way a compressed text input is read.
type compressedMode struct {
	name string
	opts []streamio.Option
}

// compressedModes are the three ways a compressed text input can be read: held in memory, spooled to a temp file and
// decoded by every worker, or streamed (the default) and decoded as it is decompressed.
func compressedModes() []compressedMode {
	return []compressedMode{
		{name: "buffered", opts: []streamio.Option{options.WithoutStreaming()}},
		{name: "spooled", opts: []streamio.Option{options.WithoutStreaming(), options.WithDecompressMemoryLimit(spoolLimit)}},
		{name: "streamed"},
	}
}

// BenchmarkE2E_CompressedInput reads NDJSON, CSV and TSV compressed with every codec, in each of the three modes (see
// compressedModes), with one worker and with all of them. first-row-ms is the time to the first document.
func BenchmarkE2E_CompressedInput(b *testing.B) {
	rows := compressedRows()
	workerCounts := []int{1, runtime.NumCPU()}
	if runtime.NumCPU() == 1 {
		workerCounts = workerCounts[:1]
	}

	for _, codecName := range compressedCodecs() {
		codec := benchdata.Codecs()[codecName]
		for _, format := range []benchdata.Format{benchdata.NDJSON, benchdata.CSV, benchdata.TSV} {
			body := benchdata.LogLines(rows, format)
			data := benchdata.Compress(b, codec, body)
			name := "in" + format.Ext() + codec.Ext
			formatOpts := readOptions(format)
			if format == benchdata.TSV {
				formatOpts = append(formatOpts, streamio.WithInputFormat(streamio.FormatTSV))
			}

			for _, mode := range compressedModes() {
				for _, workers := range workerCounts {
					b.Run(fmt.Sprintf("%s/%s/%s/workers=%d", codecName, format, mode.name, workers), func(b *testing.B) {
						opts := slices.Concat([]streamio.Option{streamio.WithParallelWorkers(workers)}, formatOpts, mode.opts)
						b.SetBytes(int64(len(body)))
						b.ReportAllocs()

						var firstTotal time.Duration
						for b.Loop() {
							start := time.Now()
							var first atomic.Int64
							_, err := streamio.ProcessReaderAt(context.Background(), sourceOf(name, data),
								func(context.Context, []byte) error {
									first.CompareAndSwap(0, int64(time.Since(start)))
									return nil
								}, opts...)
							require.NoError(b, err)
							firstTotal += time.Duration(first.Load())
						}
						b.ReportMetric(float64(firstTotal.Microseconds())/1000/float64(b.N), "first-row-ms")
					})
				}
			}
		}
	}
}

// BenchmarkE2E_CompressedParquet reads a compressed Parquet file. Parquet needs random access, so it is never
// streamed: it is held in memory, or spooled to a temp file past the memory limit.
func BenchmarkE2E_CompressedParquet(b *testing.B) {
	rows := compressedRows()
	raw, err := os.ReadFile(benchdata.File(b, benchdata.Parquet, rows))
	require.NoError(b, err)

	for _, codecName := range []string{"gzip", "zstd"} {
		codec := benchdata.Codecs()[codecName]
		data := benchdata.Compress(b, codec, string(raw))
		name := "in.parquet" + codec.Ext

		for _, mode := range []compressedMode{
			{name: "buffered"},
			{name: "spooled", opts: []streamio.Option{options.WithDecompressMemoryLimit(spoolLimit)}},
		} {
			b.Run(codecName+"/"+mode.name, func(b *testing.B) {
				opts := slices.Concat([]streamio.Option{streamio.WithParallelWorkers(runtime.NumCPU())}, mode.opts)
				b.SetBytes(int64(len(raw)))
				b.ReportAllocs()
				for b.Loop() {
					res, procErr := streamio.ProcessReaderAt(context.Background(), sourceOf(name, data),
						func(context.Context, []byte) error { return nil }, opts...)
					require.NoError(b, procErr)
					require.Equal(b, int64(rows), res.Stats.RowsRead)
				}
			})
		}
	}
}
