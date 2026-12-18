package streamio_test

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"sync/atomic"
	"testing"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/internal/benchdata"
	"github.com/AlexAslan/streamio/record"
)

// matrixRows is how many rows each file in the format matrix holds.
func matrixRows() int { return benchdata.Pick(20_000, 100_000, 2_000_000) }

// outputFormat is the streamio output format that writes f.
func outputFormat(f benchdata.Format) streamio.Format {
	switch f {
	case benchdata.CSV:
		return streamio.FormatCSV
	case benchdata.TSV:
		return streamio.FormatTSV
	case benchdata.Parquet:
		return streamio.FormatParquet
	case benchdata.Arrow:
		return streamio.FormatArrow
	case benchdata.NDJSON:
		return streamio.FormatJSON
	}
	return streamio.FormatJSON
}

// readOptions are the options that make a text file's header count as a header.
func readOptions(f benchdata.Format) []streamio.Option {
	if f == benchdata.CSV || f == benchdata.TSV {
		return []streamio.Option{streamio.WithCSVHasHeader(true)}
	}
	return nil
}

// identityTransform changes nothing; configuring it only forces the record path.
type identityTransform struct{}

func (identityTransform) Apply(rec record.Record, _ *record.Arena) (record.Record, error) {
	return rec, nil
}

// forceRecords makes a run decode and re-encode records even when its input and output formats match.
func forceRecords() streamio.Option {
	return streamio.WithRecordTransform(func() (streamio.RecordTransform, error) { return identityTransform{}, nil })
}

// fileSize returns the size of path in bytes.
func fileSize(tb testing.TB, path string) int64 {
	tb.Helper()
	st, err := os.Stat(path)
	if err != nil {
		tb.Fatalf("stat: %v", err)
	}
	return st.Size()
}

// runProcess drains path through ProcessFile once per iteration, checks the row count, and reports ns/row. It returns
// the number of output bytes of the last run.
func runProcess(b *testing.B, path string, wantRows int, opts ...streamio.Option) int64 {
	b.Helper()

	var out atomic.Int64
	sink := func(_ context.Context, doc []byte) error {
		out.Add(int64(len(doc)))
		return nil
	}
	b.SetBytes(fileSize(b, path))
	b.ReportAllocs()

	var last int64
	for b.Loop() {
		out.Store(0)
		res, err := streamio.ProcessFile(context.Background(), path, sink, opts...)
		if err != nil {
			b.Fatalf("ProcessFile: %v", err)
		}
		if res.Stats.RowsRead != int64(wantRows) {
			b.Fatalf("RowsRead = %d, want %d", res.Stats.RowsRead, wantRows)
		}
		last = out.Load()
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*wantRows), "ns/row")
	return last
}

// BenchmarkE2E_Read reads every format and writes it back in the same format, once by raw passthrough (bytes copied
// without decoding rows) and once on the record path (every row decoded and re-encoded). The gap between the two is
// what passthrough saves.
func BenchmarkE2E_Read(b *testing.B) {
	rows := matrixRows()
	for _, f := range benchdata.Formats() {
		path := benchdata.File(b, f, rows)
		for _, route := range []struct {
			name string
			opts []streamio.Option
		}{{"raw", nil}, {"records", []streamio.Option{forceRecords()}}} {
			b.Run(fmt.Sprintf("%s/%s", f, route.name), func(b *testing.B) {
				opts := append([]streamio.Option{
					streamio.WithOutputFormat(outputFormat(f)),
					streamio.WithParallelWorkers(runtime.NumCPU()),
				}, readOptions(f)...)
				runProcess(b, path, rows, append(opts, route.opts...)...)
			})
		}
	}
}

// BenchmarkE2E_Write converts one NDJSON file to every output format, to compare what each encoder costs.
func BenchmarkE2E_Write(b *testing.B) {
	rows := matrixRows()
	path := benchdata.File(b, benchdata.NDJSON, rows)
	for _, f := range benchdata.Formats() {
		b.Run(string(f), func(b *testing.B) {
			outBytes := runProcess(b, path, rows,
				streamio.WithOutputFormat(outputFormat(f)),
				streamio.WithParallelWorkers(runtime.NumCPU()))
			b.ReportMetric(float64(outBytes), "out-bytes")
		})
	}
}

// BenchmarkE2E_Filter reads NDJSON and Parquet through WithWhere, keeping about 1%, 50% and 99% of the rows, to show
// what a predicate costs and what dropping rows early saves.
func BenchmarkE2E_Filter(b *testing.B) {
	rows := matrixRows()
	for _, f := range []benchdata.Format{benchdata.NDJSON, benchdata.Parquet} {
		path := benchdata.File(b, f, rows)
		for _, keep := range []int{1, 50, 99} {
			b.Run(fmt.Sprintf("%s/keep=%d%%", f, keep), func(b *testing.B) {
				runProcess(b, path, rows,
					streamio.WithOutputFormat(outputFormat(f)),
					streamio.WithParallelWorkers(runtime.NumCPU()),
					streamio.WithWhere(fmt.Sprintf("id < %d", rows*keep/100)))
			})
		}
	}
}

// BenchmarkE2E_Profile profiles every format. Parquet and Arrow are read column by column unless a transform forces
// records, so each runs both ways to keep the two paths' cost side by side.
func BenchmarkE2E_Profile(b *testing.B) {
	rows := matrixRows()
	for _, f := range benchdata.Formats() {
		path := benchdata.File(b, f, rows)
		routes := []struct {
			name string
			opts []streamio.Option
		}{{"records", []streamio.Option{forceRecords()}}}
		if f == benchdata.Parquet || f == benchdata.Arrow {
			routes = append(routes, struct {
				name string
				opts []streamio.Option
			}{"columns", nil})
		}
		for _, route := range routes {
			b.Run(fmt.Sprintf("%s/%s", f, route.name), func(b *testing.B) {
				opts := append([]streamio.Option{streamio.WithParallelWorkers(runtime.NumCPU())}, readOptions(f)...)
				b.SetBytes(fileSize(b, path))
				b.ReportAllocs()
				for b.Loop() {
					p, err := streamio.ProfileFile(context.Background(), path, append(opts, route.opts...)...)
					if err != nil {
						b.Fatalf("ProfileFile: %v", err)
					}
					if p.Records != int64(rows) {
						b.Fatalf("Records = %d, want %d", p.Records, rows)
					}
				}
			})
		}
	}
}

// repeatedDistinct is how many distinct ids and messages BenchmarkE2E_ProfileRepeated's files hold.
const repeatedDistinct = 1000

// BenchmarkE2E_ProfileRepeated is BenchmarkE2E_Profile on Parquet and Arrow files whose columns hold few distinct
// values, the case where counting is cheap and reading dominates.
func BenchmarkE2E_ProfileRepeated(b *testing.B) {
	rows := matrixRows()
	for _, f := range []benchdata.Format{benchdata.Parquet, benchdata.Arrow} {
		path := benchdata.RepeatedFile(b, f, rows, repeatedDistinct)
		for _, route := range []struct {
			name string
			opts []streamio.Option
		}{{"records", []streamio.Option{forceRecords()}}, {"columns", nil}} {
			b.Run(fmt.Sprintf("%s/%s", f, route.name), func(b *testing.B) {
				opts := append([]streamio.Option{streamio.WithParallelWorkers(runtime.NumCPU())}, readOptions(f)...)
				b.SetBytes(fileSize(b, path))
				b.ReportAllocs()
				for b.Loop() {
					p, err := streamio.ProfileFile(context.Background(), path, append(opts, route.opts...)...)
					if err != nil {
						b.Fatalf("ProfileFile: %v", err)
					}
					if p.Records != int64(rows) {
						b.Fatalf("Records = %d, want %d", p.Records, rows)
					}
				}
			})
		}
	}
}

type rowCount struct{ n *atomic.Int64 }

func (c rowCount) Consume(batch []record.Record) error {
	c.n.Add(int64(len(batch)))
	return nil
}

func (c rowCount) ConsumeBatch(batch record.Batch) error {
	c.n.Add(int64(batch.Rows))
	return nil
}

// BenchmarkE2E_Consume reads Parquet and Arrow into a consumer that only counts rows, once as typed column vectors
// (ConsumeColumns) and once as a record per row (ConsumeFile).
func BenchmarkE2E_Consume(b *testing.B) {
	rows := matrixRows()
	opts := streamio.WithParallelWorkers(runtime.NumCPU())
	for _, f := range []benchdata.Format{benchdata.Parquet, benchdata.Arrow} {
		path := benchdata.File(b, f, rows)

		b.Run(fmt.Sprintf("%s/columns", f), func(b *testing.B) {
			countRows(b, path, rows, func(n *atomic.Int64) error {
				return streamio.ConsumeColumns(context.Background(), path,
					func() (streamio.ColumnConsumer, error) { return rowCount{n}, nil }, opts)
			})
		})
		b.Run(fmt.Sprintf("%s/records", f), func(b *testing.B) {
			countRows(b, path, rows, func(n *atomic.Int64) error {
				_, err := streamio.ConsumeFile(context.Background(), path,
					func() (streamio.RecordConsumer, error) { return rowCount{n}, nil }, opts)
				return err
			})
		})
	}
}

// countRows runs consume once per iteration and checks that it counted wantRows rows.
func countRows(b *testing.B, path string, wantRows int, consume func(n *atomic.Int64) error) {
	b.Helper()

	b.SetBytes(fileSize(b, path))
	b.ReportAllocs()
	for b.Loop() {
		var n atomic.Int64
		if err := consume(&n); err != nil {
			b.Fatalf("consume: %v", err)
		}
		if n.Load() != int64(wantRows) {
			b.Fatalf("rows = %d, want %d", n.Load(), wantRows)
		}
	}
}
