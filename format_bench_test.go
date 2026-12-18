package streamio_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/internal/benchdata"
)

// formatRoute names one way a Parquet file is delivered: raw passthrough or the generic JSON-decode route.
type formatRoute struct {
	label  string
	format streamio.Format
}

// formatRoutes are the two routes the Parquet format benchmarks compare.
//
//nolint:gochecknoglobals // read-only benchmark table
var formatRoutes = []formatRoute{
	{label: "parquet-raw", format: streamio.FormatParquet},
	{label: "json-decode", format: streamio.FormatJSON},
}

// benchFixture sizes the default Parquet fixture the format benchmarks read.
const (
	benchRows         = 20_000
	benchRowsPerGroup = 2_000
)

// runFormatBench drains path once per benchmark iteration via ProcessFile with the given format and
// worker count, asserting the row count came back right, and reports ns/row.
func runFormatBench(b *testing.B, path string, format streamio.Format, workers, wantRows int) {
	b.Helper()

	ctx := context.Background()
	sink := func(context.Context, []byte) error { return nil }
	b.ReportAllocs()

	for b.Loop() {
		result, err := streamio.ProcessFile(
			ctx, path, sink,
			streamio.WithOutputFormat(format),
			streamio.WithParallelWorkers(workers),
		)
		if err != nil {
			b.Fatalf("ProcessFile: %v", err)
		}
		if result.Stats.RowsRead != int64(wantRows) {
			b.Fatalf("Stats.RowsRead = %d, want %d", result.Stats.RowsRead, wantRows)
		}
	}

	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*wantRows), "ns/row")
}

// BenchmarkProcessFile_ParquetFormats quantifies what raw passthrough buys over the JSON-decode
// route — which is the generic record path, the only way Parquet→JSON is produced — on the same
// file, across schema shapes with very different JSON-encoding cost:
// "narrow" (scalar-only, cheapest possible JSON encode), "wide" (strings + a small map, the
// original fixture), and "map-heavy" (a large map, the most expensive reconstruction path in
// parquet/record_decoder.go's mapKeys/mapVals zipping). Compare ns/row and B/op per shape — raw
// passthrough's win should grow with encoding cost, since it skips that cost entirely regardless
// of shape.
func BenchmarkProcessFile_ParquetFormats(b *testing.B) {
	type shape struct {
		name string
		path string
		rows int
	}

	shapes := []shape{
		{name: "narrow", path: benchdata.Parquet(b, benchdata.Narrow, benchRows, benchRowsPerGroup), rows: benchRows},
		{name: "wide", path: benchdata.Parquet(b, benchdata.Wide, benchRows, benchRowsPerGroup), rows: benchRows},
		{name: "map-heavy", path: benchdata.Parquet(b, benchdata.MapHeavy, 5_000, 500), rows: 5_000},
	}

	for _, s := range shapes {
		b.Run(s.name, func(b *testing.B) {
			for _, route := range formatRoutes {
				b.Run(route.label, func(b *testing.B) {
					runFormatBench(b, s.path, route.format, 1, s.rows)
				})
			}
		})
	}
}

// BenchmarkProcessFile_ParquetFormats_RowGroupSize checks whether raw passthrough's per-row cost
// depends on row-group granularity: each dispatched item is a whole row group re-framed as a
// standalone file, so very small row groups mean more, smaller writer invocations, while the
// JSON-decode route's per-row cost shouldn't move at all since it never sees row-group
// boundaries. Coarser row groups should make raw passthrough's ns/row roughly flat or improve
// slightly; the JSON-decode column should stay flat throughout, as a control.
func BenchmarkProcessFile_ParquetFormats_RowGroupSize(b *testing.B) {
	const rows = 20_000

	rowsPerGroup := []int{500, 2_000, 10_000, rows}

	for _, rpg := range rowsPerGroup {
		path := benchdata.Parquet(b, benchdata.Wide, rows, rpg)
		b.Run(fmt.Sprintf("rowGroupSize=%d", rpg), func(b *testing.B) {
			for _, route := range formatRoutes {
				b.Run(route.label, func(b *testing.B) {
					runFormatBench(b, path, route.format, 1, rows)
				})
			}
		})
	}
}

// BenchmarkProcessFile_ParquetFormats_Workers measures how each route parallelizes across
// row-group decode workers. Raw passthrough is a verbatim compressed-byte copy
// (I/O/memcpy-bound), while JSON-decode does real per-value CPU work and allocates a document per
// row; the two are expected to scale differently with added workers.
func BenchmarkProcessFile_ParquetFormats_Workers(b *testing.B) {
	const rows = 100_000
	const rowsPerGroup = 6_250 // 16 row groups, enough to keep every worker count below busy.

	path := benchdata.Parquet(b, benchdata.Wide, rows, rowsPerGroup)

	workerCounts := []int{1, 2, 4, 8, runtime.NumCPU()}
	seen := map[int]bool{}
	unique := workerCounts[:0]
	for _, n := range workerCounts {
		if !seen[n] {
			seen[n] = true
			unique = append(unique, n)
		}
	}

	for _, route := range formatRoutes {
		b.Run(route.label, func(b *testing.B) {
			for _, workers := range unique {
				b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
					runFormatBench(b, path, route.format, workers, rows)
				})
			}
		})
	}
}

// BenchmarkProcessFile_NDJSON guards against ProcessFile's own routing switch (inputFormat
// detection, then the raw-versus-generic branch in ProcessFile) picking up overhead that
// would affect every format, including NDJSON's. This is deliberately a single case, not a
// doc-size/worker table — jsonio's own test package already has dedicated benchmarks
// (BenchmarkNDJSONProcess, BenchmarkNDJSONProcessParallel) covering that scaling; this one exists
// to catch a regression in the shared dispatch layer above it, which those can't see since they
// drive NewRawSource and pool.RunRaw directly, bypassing ProcessFile's routing entirely.
func BenchmarkProcessFile_NDJSON(b *testing.B) {
	const rows = 20_000

	path := filepath.Join(b.TempDir(), "bench.ndjson")
	var buf strings.Builder
	for i := range rows {
		fmt.Fprintf(&buf, `{"id":%d,"msg":"a reasonably representative log line"}`+"\n", i)
	}
	if err := os.WriteFile(path, []byte(buf.String()), 0o600); err != nil {
		b.Fatalf("write ndjson: %v", err)
	}

	runFormatBench(b, path, streamio.FormatJSON, 1, rows)
}
