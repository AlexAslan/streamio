package rangeio_test

import (
	"bytes"
	"context"
	"io"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/rangeio"
	"github.com/AlexAslan/streamio/record"
)

// fileRangeReader serves ranges of a local file after a fixed delay, standing in for an object store.
type fileRangeReader struct {
	f       *os.File
	latency time.Duration
}

func (r fileRangeReader) ReadRange(ctx context.Context, off, length int64) (io.ReadCloser, error) {
	select {
	case <-time.After(r.latency):
	case <-ctx.Done():
		return nil, ctx.Err() //nolint:wrapcheck // test double
	}
	buf := make([]byte, length)
	if _, err := r.f.ReadAt(buf, off); err != nil {
		return nil, err //nolint:wrapcheck // test double
	}
	return io.NopCloser(bytes.NewReader(buf)), nil
}

type rowCounter struct{ rows *atomic.Int64 }

func (c rowCounter) ConsumeBatch(b record.Batch) error {
	c.rows.Add(int64(b.Rows))
	return nil
}

// benchEnv is what a BenchmarkE2E_Remote run was asked to do, read from the environment.
type benchEnv struct {
	path      string
	columns   []string
	latency   time.Duration
	block     int
	cache     int
	readAhead int
	local     bool
}

func envInt(name string, fallback int) int {
	v, ok := os.LookupEnv(name)
	if !ok {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func readBenchEnv() benchEnv {
	e := benchEnv{
		path:      os.Getenv("STREAMIO_BENCH_FILE"),
		block:     envInt("STREAMIO_BENCH_BLOCK", 0),
		cache:     envInt("STREAMIO_BENCH_CACHE", 0),
		readAhead: envInt("STREAMIO_BENCH_READAHEAD", -1),
		local:     os.Getenv("STREAMIO_BENCH_LOCAL") == "1",
	}
	e.latency, _ = time.ParseDuration(os.Getenv("STREAMIO_BENCH_LATENCY"))
	if c := os.Getenv("STREAMIO_BENCH_COLUMNS"); c != "" {
		e.columns = strings.Split(c, ",")
	}
	return e
}

func (e benchEnv) options(workers int) []rangeio.Option {
	opts := []rangeio.Option{rangeio.WithWorkers(workers)}
	if e.block > 0 {
		opts = append(opts, rangeio.WithBlockSize(e.block))
	}
	if e.cache > 0 {
		opts = append(opts, rangeio.WithCacheBlocks(e.cache))
	}
	if e.readAhead >= 0 {
		opts = append(opts, rangeio.WithReadAhead(e.readAhead))
	}
	return opts
}

// consume reads src once and returns the number of rows it delivered.
func (e benchEnv) consume(src streamio.Source, workers int) (int64, error) {
	var rows atomic.Int64
	opts := []streamio.Option{streamio.WithParallelWorkers(workers)}
	if !strings.HasSuffix(e.path, ".parquet") {
		res, err := streamio.ProcessReaderAt(context.Background(), src,
			func(context.Context, []byte) error { return nil }, opts...)
		return res.Stats.RowsRead, err //nolint:wrapcheck // benchmark helper
	}
	if e.columns != nil {
		opts = append(opts, streamio.WithColumns(e.columns...))
	}
	err := streamio.ConsumeColumnsReaderAt(context.Background(), src,
		func() (streamio.ColumnConsumer, error) { return rowCounter{&rows}, nil }, opts...)
	return rows.Load(), err //nolint:wrapcheck // benchmark helper
}

// BenchmarkE2E_Remote reads a large file through a ReaderAt with injected latency. It needs a file and is
// skipped without one; run a single case per process, for example:
//
//	STREAMIO_BENCH_FILE=mid.parquet STREAMIO_BENCH_LATENCY=20ms STREAMIO_BENCH_BLOCK=8388608 \
//	  go test -run '^$' -bench BenchmarkE2E_Remote -benchtime=1x ./rangeio
//
// STREAMIO_BENCH_LOCAL=1 reads the file directly for a baseline, STREAMIO_BENCH_COLUMNS=a,b projects
// Parquet columns, and STREAMIO_BENCH_CACHE and STREAMIO_BENCH_READAHEAD set the cache blocks and
// read-ahead.
func BenchmarkE2E_Remote(b *testing.B) {
	e := readBenchEnv()
	if e.path == "" {
		b.Skip("set STREAMIO_BENCH_FILE to a large .parquet or .ndjson file")
	}
	const workers = 16

	f, err := os.Open(e.path)
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	for b.Loop() {
		src := streamio.Source{Reader: f, Size: st.Size(), Name: e.path}
		var ra *rangeio.ReaderAt
		if !e.local {
			info := rangeio.Info{Name: "bench://" + e.path, Size: st.Size()}
			rr := fileRangeReader{f, e.latency}
			if ra, err = rangeio.New(context.Background(), info, rr, e.options(workers)...); err != nil {
				b.Fatal(err)
			}
			src.Reader = ra
		}

		rows, consumeErr := e.consume(src, workers)
		if consumeErr != nil {
			b.Fatal(consumeErr)
		}
		b.ReportMetric(float64(rows), "rows")
		if ra != nil {
			stats := ra.Stats()
			b.ReportMetric(float64(stats.Requests), "requests")
			b.ReportMetric(100*float64(stats.Bytes)/float64(st.Size()), "%fetched")
			_ = ra.Close()
		}
	}
}
