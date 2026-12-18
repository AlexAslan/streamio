package streamsplit_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/AlexAslan/streamio/internal/benchdata"
	"github.com/AlexAslan/streamio/internal/streamsplit"
)

// splitRows is how many rows of text the splitter benchmarks cut.
func splitRows() int { return benchdata.Pick(50_000, 400_000, 2_000_000) }

// drainChunks cuts r into chunks with callers goroutines sharing one Splitter, until the stream ends, and returns the
// bytes they received.
func drainChunks(b *testing.B, r io.Reader, cfg streamsplit.Config, callers int) int {
	b.Helper()

	s := streamsplit.New(r, cfg)
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		total int
	)
	for range callers {
		wg.Go(func() {
			got := 0
			for {
				c, err := s.Next(context.Background())
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					b.Errorf("Next: %v", err)
					break
				}
				got += len(c.Data)
				c.Release()
			}
			mu.Lock()
			total += got
			mu.Unlock()
		})
	}
	wg.Wait()
	return total
}

// BenchmarkSplitter_Throughput cuts NDJSON (a plain newline search) and CSV (a quote-aware one) into chunks of three
// sizes, to show what the row-boundary search costs on top of reading.
func BenchmarkSplitter_Throughput(b *testing.B) {
	rows := splitRows()
	for _, tc := range []struct {
		format     benchdata.Format
		quoteAware bool
	}{{benchdata.NDJSON, false}, {benchdata.CSV, true}} {
		body := []byte(benchdata.LogLines(rows, tc.format))
		for _, chunk := range []int{256 << 10, 1 << 20, 4 << 20} {
			b.Run(fmt.Sprintf("%s/chunk=%dKiB", tc.format, chunk>>10), func(b *testing.B) {
				cfg := streamsplit.Config{ChunkSize: chunk, QuoteAware: tc.quoteAware}
				b.SetBytes(int64(len(body)))
				b.ReportAllocs()
				for b.Loop() {
					if got := drainChunks(b, bytes.NewReader(body), cfg, 1); got != len(body) {
						b.Fatalf("got %d bytes, want %d", got, len(body))
					}
				}
			})
		}
	}
}

// BenchmarkSplitter_Callers has several goroutines take chunks from one Splitter, as the decode workers do, to show
// whether handing chunks out serially limits how many can decode at once.
func BenchmarkSplitter_Callers(b *testing.B) {
	body := []byte(benchdata.LogLines(splitRows(), benchdata.NDJSON))
	cfg := streamsplit.Config{ChunkSize: 4 << 20}
	for _, callers := range []int{1, 4, 16} {
		b.Run(fmt.Sprintf("callers=%d", callers), func(b *testing.B) {
			b.SetBytes(int64(len(body)))
			b.ReportAllocs()
			for b.Loop() {
				if got := drainChunks(b, bytes.NewReader(body), cfg, callers); got != len(body) {
					b.Fatalf("got %d bytes, want %d", got, len(body))
				}
			}
		})
	}
}

// BenchmarkSplitter_FirstChunk measures how long the first chunk takes to arrive from a slow stream, to show what the
// small first chunk (the ramp) saves over waiting for a whole one.
func BenchmarkSplitter_FirstChunk(b *testing.B) {
	body := []byte(benchdata.LogLines(splitRows(), benchdata.NDJSON))
	cfg := streamsplit.Config{ChunkSize: 4 << 20}
	b.ReportAllocs()

	var total time.Duration
	for b.Loop() {
		s := streamsplit.New(bytes.NewReader(body), cfg)
		start := time.Now()
		c, err := s.Next(context.Background())
		if err != nil {
			b.Fatalf("Next: %v", err)
		}
		total += time.Since(start)
		c.Release()
	}
	b.ReportMetric(float64(total.Nanoseconds())/float64(b.N), "first-chunk-ns")
}
