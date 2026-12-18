package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"
)

// runConvertBenchCase is one BenchmarkE2E_Convert case: an input
// file already on disk, the --out-format to convert it to, and any extra flags that format needs.
type runConvertBenchCase struct {
	label        string
	in           string
	inFormat     string
	outFormat    string
	outExt       string
	batchSize    int
	csvHasHeader bool
}

// runConvertBench runs one case's conversion once per iteration, each to its own fresh --out path, and
// reports ns/row for totalRows.
func runConvertBench(b *testing.B, tc runConvertBenchCase, dir string, totalRows int) {
	b.Helper()
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		out := filepath.Join(dir, fmt.Sprintf("out-%s-%d%s", tc.label, i, tc.outExt))
		flags := convertFlags{
			in: tc.in, out: out, inFormat: tc.inFormat, batchSize: tc.batchSize,
			csvHasHeader: tc.csvHasHeader,
		}
		if err := runConvert(context.Background(), flags, tc.outFormat); err != nil {
			b.Fatalf("runConvert: %v", err)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*totalRows), "ns/row")
}

// benchFormat is one format benchAllPairCases's matrix covers.
type benchFormat struct {
	name         string
	ext          string
	csvHasHeader bool
}

// benchFormats lists every format the matrix covers, in a fixed order so benchmark names are
// stable across runs.
func benchFormats() []benchFormat {
	return []benchFormat{
		{name: "json", ext: ".json"},
		{name: "parquet", ext: ".parquet"},
		{name: "csv", ext: ".csv", csvHasHeader: true},
		{name: "tsv", ext: ".tsv", csvHasHeader: true},
		{name: "arrow", ext: ".arrow"},
	}
}

// buildBenchFixtures converts jsonIn to every format in benchFormats once, in dir, using batchSize
// for every Parquet/Arrow fixture (0 leaves it at the library default). It returns each format's
// fixture path keyed by name, reused as the input for every in-> pair below rather than
// reconverting from JSON per case.
func buildBenchFixtures(b *testing.B, jsonIn, dir string, batchSize int) map[string]string {
	b.Helper()

	paths := make(map[string]string, len(benchFormats()))
	for _, f := range benchFormats() {
		if f.name == "json" {
			paths["json"] = jsonIn
			continue
		}
		path := filepath.Join(dir, "fixture"+f.ext)
		flags := convertFlags{in: jsonIn, out: path, csvHasHeader: f.csvHasHeader, batchSize: batchSize}
		if err := runConvert(context.Background(), flags, f.name); err != nil {
			b.Fatalf("preparing %s fixture: %v", f.name, err)
		}
		paths[f.name] = path
	}
	return paths
}

// benchAllPairCases builds one runConvertBenchCase per in->out pair across every format in
// benchFormats (5*5 = 25 cases, including same-format passthrough/self-conversion), given each
// format's fixture path from buildBenchFixtures. batchSize is applied to every case whose output
// is Parquet or Arrow, the two formats whose writer needs one to stay under Parquet's row-group cap
// at large scale (0 leaves it at the library default, used by BenchmarkE2E_Convert below large scale).
func benchAllPairCases(fixtures map[string]string, batchSize int) []runConvertBenchCase {
	formats := benchFormats()
	cases := make([]runConvertBenchCase, 0, len(formats)*len(formats))
	for _, in := range formats {
		for _, out := range formats {
			tc := runConvertBenchCase{
				label:        in.name + "-to-" + out.name,
				in:           fixtures[in.name],
				inFormat:     in.name,
				outFormat:    out.name,
				outExt:       out.ext,
				csvHasHeader: in.csvHasHeader || out.csvHasHeader,
			}
			if out.name == "parquet" || out.name == "arrow" {
				tc.batchSize = batchSize
			}
			cases = append(cases, tc)
		}
	}
	return cases
}

// BenchmarkE2E_Convert measures the CLI's actual entry point end-to-end — flag-to-option wiring in
// runConvert plus real file I/O through fileWriter/newlineWriter — for every (input format, output
// format) pair the CLI supports (5*5 = 25, including same-format passthrough/self-conversion).
// Each fixture is written once outside the timed loop; every iteration writes a fresh --out file
// since fileWriter truncates on create.
//
// The row count follows STREAMIO_BENCH_SCALE: 5,000 (ci), 20,000 (local) or 10,000,000 (large). At large scale every
// Parquet or Arrow output and fixture gets an explicit batch size of 1,000: the library's default (512) would produce
// roughly 19,531 row groups, uncomfortably close to parquet-go's 32,767-row-group cap (see streaming_encoder.go and
// TestRunConvert_TooSmallBatchSizeGetsAnActionableError).
//
// parquet-to-parquet is the raw-passthrough-turned-generic-path case (see streamio.go's WithSingleFileOutput routing
// rule and TestRunConvert_ParquetToParquetProducesOneValidFile), so this benchmark passing is also a regression guard.
func BenchmarkE2E_Convert(b *testing.B) {
	rows := benchScale(5_000, 20_000, 10_000_000)
	batchSize := benchScale(0, 0, 1_000)
	rowsPerGroup := benchScale(1_000, 2_000, 1_000)

	jsonIn := writeNDJSONFixture(b, rows)
	dir := b.TempDir()

	// The Parquet fixture needs its own row-group size, distinct from the batch size every other fixture and every
	// benchmark case uses, so it is built directly rather than through buildBenchFixtures's single batchSize.
	fixtures := buildBenchFixtures(b, jsonIn, dir, batchSize)
	fixtures["parquet"] = writeParquetFixture(b, rows, rowsPerGroup)

	for _, tc := range benchAllPairCases(fixtures, batchSize) {
		b.Run(tc.label, func(b *testing.B) {
			runConvertBench(b, tc, dir, rows)
		})
	}
}

// BenchmarkE2E_ConvertCompressed converts an NDJSON file compressed with gzip or zstd to plain NDJSON, then to
// Parquet, to show what reading a compressed input costs through the CLI.
func BenchmarkE2E_ConvertCompressed(b *testing.B) {
	rows := benchScale(5_000, 20_000, 1_000_000)
	plain := writeNDJSONFixture(b, rows)
	raw, err := os.ReadFile(plain)
	if err != nil {
		b.Fatal(err)
	}

	dir := b.TempDir()
	for _, codec := range []string{"gzip", "zstd"} {
		in := filepath.Join(dir, "in.json."+map[string]string{"gzip": "gz", "zstd": "zst"}[codec])
		compressFixture(b, in, codec, raw)

		for _, out := range []string{"json", "parquet"} {
			b.Run(codec+"-to-"+out, func(b *testing.B) {
				runConvertBench(b, runConvertBenchCase{
					label: codec + "-to-" + out, in: in, outFormat: out, outExt: "." + out,
				}, dir, rows)
			})
		}
	}
}

// BenchmarkE2E_Stats runs the stats subcommand over an NDJSON file, with the table rendered to nowhere.
func BenchmarkE2E_Stats(b *testing.B) {
	rows := benchScale(5_000, 20_000, 1_000_000)
	in := writeNDJSONFixture(b, rows)
	b.ReportAllocs()

	for b.Loop() {
		flags := statsFlags{in: in, output: outputTable, top: defaultStatsTop, maxValueWidth: defaultMaxValueWidth}
		if err := runStats(context.Background(), io.Discard, flags); err != nil {
			b.Fatalf("runStats: %v", err)
		}
	}
}

// compressFixture writes raw to path compressed with codec ("gzip" or "zstd").
func compressFixture(tb testing.TB, path, codec string, raw []byte) {
	tb.Helper()

	var buf bytes.Buffer
	var w io.WriteCloser
	switch codec {
	case "gzip":
		w = gzip.NewWriter(&buf)
	case "zstd":
		zw, err := zstd.NewWriter(&buf)
		if err != nil {
			tb.Fatalf("zstd writer: %v", err)
		}
		w = zw
	default:
		tb.Fatalf("unknown codec %q", codec)
	}
	if _, err := w.Write(raw); err != nil {
		tb.Fatalf("compress: %v", err)
	}
	if err := w.Close(); err != nil {
		tb.Fatalf("close compressor: %v", err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		tb.Fatalf("write %s: %v", path, err)
	}
}
