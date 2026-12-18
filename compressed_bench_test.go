package streamio_test

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/internal/benchdata"
	"github.com/AlexAslan/streamio/internal/options"
)

// benchCompressedRows is how many rows the compressed benchmarks read; the default is large enough to pass the 64 MiB
// memory limit, so the large-input path (spool or stream) is what is measured.
func benchCompressedRows(b *testing.B) int {
	b.Helper()
	if v := os.Getenv("STREAMIO_BENCH_ROWS"); v != "" {
		n, err := strconv.Atoi(v)
		require.NoError(b, err)
		return n
	}
	return 400_000
}

// BenchmarkCompressedInput compares the two ways a large compressed input is read: spooled to a temp file and then
// decoded by every worker, or streamed and decoded by one worker. first-row-ms is the time to the first document.
func BenchmarkCompressedInput(b *testing.B) {
	rows := benchCompressedRows(b)
	for _, format := range []string{"ndjson", "csv"} {
		body := benchdata.LogLines(rows, format == "csv")
		data := benchdata.Compress(b, benchdata.Codecs()["gzip"], body)
		name := "in." + format + ".gz"
		formatOpts := []streamio.Option{}
		if format == "csv" {
			formatOpts = append(formatOpts, streamio.WithCSVHasHeader(true))
		}

		for _, mode := range []string{"spool", "stream"} {
			for _, workers := range []int{1, runtime.NumCPU()} {
				b.Run(fmt.Sprintf("%s/%s/workers=%d", format, mode, workers), func(b *testing.B) {
					opts := append([]streamio.Option{streamio.WithParallelWorkers(workers)}, formatOpts...)
					if mode == "spool" {
						opts = append(opts, options.WithoutStreaming())
					}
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
					b.ReportMetric(float64(firstTotal.Milliseconds())/float64(b.N), "first-row-ms")
				})
			}
		}
	}
}
