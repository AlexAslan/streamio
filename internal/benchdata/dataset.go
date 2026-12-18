package benchdata

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// scoreFraction is added to every score, so the scores are not whole numbers.
const scoreFraction = 0.5

// groups is how many row groups (Parquet) or record batches (Arrow) File splits a file into, so several workers have
// something to claim.
const groups = 8

// logRow is one row of the shared dataset, the same columns LogLines writes as text.
type logRow struct {
	Level   string  `parquet:"level"`
	Host    string  `parquet:"host"`
	Message string  `parquet:"message"`
	ID      int64   `parquet:"id"`
	Score   float64 `parquet:"score"`
}

// logRowAt returns row i. With distinct above zero the id and message repeat every distinct rows instead of being
// unique, so a profile has few values to count.
func logRowAt(i, distinct int) logRow {
	n := i
	if distinct > 0 {
		n = i % distinct
	}
	return logRow{
		ID:      int64(n),
		Level:   "info",
		Host:    fmt.Sprintf("host-%d", i%hosts),
		Message: fmt.Sprintf("request %d served from cache, route /api/v1/items/%d", n, i%routes),
		Score:   float64(i%scores) + scoreFraction,
	}
}

// File writes rows rows of the shared dataset in format f to a fresh temp dir and returns the path. The text formats
// hold exactly LogLines(rows, f); Parquet and Arrow hold the same values, in eight row groups or record batches.
func File(tb testing.TB, f Format, rows int) string {
	tb.Helper()

	return fileOf(tb, f, rows, 0)
}

// RepeatedFile is File for Parquet or Arrow with an id and message that repeat every distinct rows, so profiling it
// counts few distinct values where File's two unique columns make it count one per row.
func RepeatedFile(tb testing.TB, f Format, rows, distinct int) string {
	tb.Helper()

	return fileOf(tb, f, rows, distinct)
}

func fileOf(tb testing.TB, f Format, rows, distinct int) string {
	tb.Helper()

	path := filepath.Join(tb.TempDir(), "bench"+f.Ext())
	switch f {
	case NDJSON, CSV, TSV:
		if err := os.WriteFile(path, []byte(LogLines(rows, f)), 0o600); err != nil {
			tb.Fatalf("write %s: %v", path, err)
		}
	case Parquet:
		data := make([]logRow, rows)
		for i := range data {
			data[i] = logRowAt(i, distinct)
		}
		return writeParquet(tb, "bench.parquet", data, max((rows+groups-1)/groups, 1))
	case Arrow:
		writeArrow(tb, path, rows, distinct)
	default:
		tb.Fatalf("unknown format %q", f)
	}
	return path
}

func writeArrow(tb testing.TB, path string, rows, distinct int) {
	tb.Helper()

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "level", Type: arrow.BinaryTypes.String},
		{Name: "host", Type: arrow.BinaryTypes.String},
		{Name: "message", Type: arrow.BinaryTypes.String},
		{Name: "score", Type: arrow.PrimitiveTypes.Float64},
	}, nil)

	out, err := os.Create(path)
	if err != nil {
		tb.Fatalf("create %s: %v", path, err)
	}
	defer out.Close()

	alloc := memory.NewGoAllocator()
	w, err := ipc.NewFileWriter(out, ipc.WithSchema(schema), ipc.WithAllocator(alloc))
	if err != nil {
		tb.Fatalf("NewFileWriter: %v", err)
	}

	perBatch := max((rows+groups-1)/groups, 1)
	for start := 0; start < rows; start += perBatch {
		end := min(start+perBatch, rows)
		ids := array.NewInt64Builder(alloc)
		levels, hostNames := array.NewStringBuilder(alloc), array.NewStringBuilder(alloc)
		messages := array.NewStringBuilder(alloc)
		scoreVals := array.NewFloat64Builder(alloc)
		for i := start; i < end; i++ {
			r := logRowAt(i, distinct)
			ids.Append(r.ID)
			levels.Append(r.Level)
			hostNames.Append(r.Host)
			messages.Append(r.Message)
			scoreVals.Append(r.Score)
		}
		cols := []arrow.Array{
			ids.NewArray(), levels.NewArray(), hostNames.NewArray(), messages.NewArray(), scoreVals.NewArray(),
		}
		rec := array.NewRecordBatch(schema, cols, int64(end-start))
		err = w.Write(rec)
		rec.Release()
		for _, c := range cols {
			c.Release()
		}
		if err != nil {
			tb.Fatalf("write batch: %v", err)
		}
	}
	if err = w.Close(); err != nil {
		tb.Fatalf("close writer: %v", err)
	}
	if err = out.Close(); err != nil {
		tb.Fatalf("close file: %v", err)
	}
}
