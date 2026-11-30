package pool_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/AlexAslan/streamio/internal/options"
	"github.com/AlexAslan/streamio/internal/pool"
)

// batchRawSource emits a fixed number of equally sized batches shared between however many workers
// call DecodeRaw, so the benchmark measures the pool's dispatch path rather than any decoder.
type batchRawSource struct {
	batch   [][]byte
	batches int64
	next    atomic.Int64
}

func (s *batchRawSource) Close() error { return nil }

func (s *batchRawSource) DecodeRaw(ctx context.Context, out chan<- [][]byte, _ *pool.DecodeStats) error {
	for s.next.Add(1) <= s.batches {
		select {
		case out <- s.batch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// BenchmarkRunRaw_Dispatch measures dispatching many small documents to a no-op sink, which is
// where per-document bookkeeping in the dispatch workers shows up and where adding workers shows
// whether they contend.
func BenchmarkRunRaw_Dispatch(b *testing.B) {
	const batches, perBatch = 400, 512

	docs := make([][]byte, perBatch)
	for i := range docs {
		docs[i] = []byte(`{"id":1}`)
	}
	sink := func(context.Context, []byte) error { return nil }

	for _, workers := range []int{1, 4, 8} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			cfg := options.New(options.WithParallelWorkers(workers))
			b.ReportAllocs()
			b.SetBytes(batches * perBatch)

			for b.Loop() {
				src := &batchRawSource{batch: docs, batches: batches}
				res, err := pool.RunRaw(context.Background(), cfg, src, sink)
				if err != nil {
					b.Fatal(err)
				}
				if res.Stats.DocumentsDispatched != batches*perBatch {
					b.Fatalf("dispatched %d, want %d", res.Stats.DocumentsDispatched, batches*perBatch)
				}
			}
		})
	}
}
