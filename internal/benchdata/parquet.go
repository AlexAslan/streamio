package benchdata

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	parquetgo "github.com/parquet-go/parquet-go"
)

// Shape is the schema of a Parquet fixture.
type Shape string

// The Parquet fixture shapes, from cheapest to most expensive to turn into JSON.
const (
	// Narrow is scalar-only, so it isolates per-value token writing from string and map reconstruction.
	Narrow Shape = "narrow"
	// Wide has strings and a small map, so per-value JSON encoding shows up.
	Wide Shape = "wide"
	// MapHeavy has a large map per row, the most expensive part of the generic decode route.
	MapHeavy Shape = "map-heavy"
)

// Constants shaping the generated values.
const (
	// scoreStep is the increment between consecutive rows' scores.
	scoreStep = 1.5
	// epochMillis is the first row's timestamp, 2024-01-01T00:00:00Z in milliseconds.
	epochMillis = 1704067200000
	// hostCount is how many distinct hosts the Wide shape cycles through.
	hostCount = 128
)

// mapEntries is how many keys each MapHeavy row's map holds.
const mapEntries = 20

type wideRow struct {
	Attributes map[string]string `parquet:"attributes"`
	Label      string            `parquet:"label"`
	Host       string            `parquet:"host"`
	Message    string            `parquet:"message"`
	ID         int64             `parquet:"id"`
	Timestamp  int64             `parquet:"timestamp"`
	Score      float64           `parquet:"score"`
}

type narrowRow struct {
	ID     int64   `parquet:"id"`
	Score  float64 `parquet:"score"`
	Active bool    `parquet:"active"`
}

type mapHeavyRow struct {
	Attributes map[string]string `parquet:"attributes"`
	ID         int64             `parquet:"id"`
}

// ParquetShape writes a rows-row file of the given shape, split into row groups of rowsPerGroup, to a fresh temp dir
// and returns its path.
func ParquetShape(tb testing.TB, shape Shape, rows, rowsPerGroup int) string {
	tb.Helper()

	name := fmt.Sprintf("bench-%s.parquet", shape)
	switch shape {
	case Narrow:
		data := make([]narrowRow, rows)
		for i := range data {
			data[i] = narrowRow{ID: int64(i), Score: float64(i) * scoreStep, Active: i%2 == 0}
		}
		return writeParquet(tb, name, data, rowsPerGroup)
	case MapHeavy:
		data := make([]mapHeavyRow, rows)
		for i := range data {
			attrs := make(map[string]string, mapEntries)
			for j := range mapEntries {
				attrs[fmt.Sprintf("key%d", j)] = fmt.Sprintf("val-%d-%d", i, j)
			}
			data[i] = mapHeavyRow{ID: int64(i), Attributes: attrs}
		}
		return writeParquet(tb, name, data, rowsPerGroup)
	case Wide:
		data := make([]wideRow, rows)
		for i := range data {
			data[i] = wideRow{
				ID:         int64(i),
				Timestamp:  epochMillis + int64(i),
				Score:      float64(i) * scoreStep,
				Label:      fmt.Sprintf("label-%d", i),
				Host:       fmt.Sprintf("host-%d.example.internal", i%hostCount),
				Message:    fmt.Sprintf("a reasonably representative log line for record %d", i),
				Attributes: map[string]string{"service": "checkout", "region": "eu-west-1"},
			}
		}
		return writeParquet(tb, name, data, rowsPerGroup)
	default:
		tb.Fatalf("unknown Parquet shape %q", shape)
		return ""
	}
}

func writeParquet[T any](tb testing.TB, name string, rows []T, rowsPerGroup int) string {
	tb.Helper()

	path := filepath.Join(tb.TempDir(), name)
	f, err := os.Create(path)
	if err != nil {
		tb.Fatalf("create: %v", err)
	}
	w := parquetgo.NewGenericWriter[T](f, parquetgo.MaxRowsPerRowGroup(int64(rowsPerGroup)))
	if _, err = w.Write(rows); err != nil {
		tb.Fatalf("write: %v", err)
	}
	if err = w.Close(); err != nil {
		tb.Fatalf("close writer: %v", err)
	}
	if err = f.Close(); err != nil {
		tb.Fatalf("close file: %v", err)
	}
	return path
}
