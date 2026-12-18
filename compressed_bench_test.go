package streamio_test

import (
	"bytes"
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

func benchCompressedBody(rows int, csv bool) string {
	var sb bytes.Buffer
	if csv {
		sb.WriteString("id,level,host,message,score\n")
	}
	for i := range rows {
		if csv {
			fmt.Fprintf(&sb, "%d,info,host-%d,\"request %d served from cache, route /api/v1/items/%d\",%d.5\n",
				i, i%97, i, i%1000, i%100)
			continue
		}
		fmt.Fprintf(&sb,
			"{\"id\":%d,\"level\":\"info\",\"host\":\"host-%d\","+
				"\"message\":\"request %d served from cache, route /api/v1/items/%d\",\"score\":%d.5}\n",
			i, i%97, i, i%1000, i%100)
	}
	return sb.String()
}

// BenchmarkCompressedInput compares the two ways a large compressed input is read: spooled to a temp file and then
// decoded by every worker, or streamed and decoded by one worker. first-row-ms is the time to the first document.
func BenchmarkCompressedInput(b *testing.B) {
	rows := benchCompressedRows(b)
	for _, format := range []string{"ndjson", "csv"} {
		body := benchCompressedBody(rows, format == "csv")
		data := compressWith(b, codecs()["gzip"], body)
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
					for range b.N {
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
