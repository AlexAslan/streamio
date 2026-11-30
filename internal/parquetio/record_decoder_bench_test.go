package parquetio_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"testing"

	"github.com/AlexAslan/streamio/internal/options"
	"github.com/AlexAslan/streamio/internal/parquetio"
	"github.com/AlexAslan/streamio/record"
)

type benchScalarRow struct {
	Name   string  `parquet:"name"`
	Email  string  `parquet:"email"`
	ID     int64   `parquet:"id"`
	Score  float64 `parquet:"score"`
	Active bool    `parquet:"active"`
}

type benchMapRow struct {
	Attributes map[string]string `parquet:"attributes"`
	Name       string            `parquet:"name"`
	ID         int64             `parquet:"id"`
}

// BenchmarkRecordDecoder_DecodeAll measures decoding a whole file into records, batch by batch,
// the way the pool drives a decoder. allocs/op divided by rows is the per-row cost.
func BenchmarkRecordDecoder_DecodeAll(b *testing.B) {
	const rowCount, batchSize = 20000, 512

	scalarPath, mapPath := writeDecodeFixtures(b, rowCount)

	for _, tc := range []struct{ name, path string }{{"scalar", scalarPath}, {"map", mapPath}} {
		b.Run(tc.name, func(b *testing.B) {
			src := openSource(b, tc.path)
			cfg := options.New(options.WithBatchSize(batchSize), options.WithParallelWorkers(1))
			batch := make([]record.Record, batchSize)

			decodeAllBench(b, cfg, src, batch, rowCount)
			b.ReportMetric(float64(rowCount), "rows/op")
		})
	}
}

// writeDecodeFixtures writes one scalar-column and one map-column Parquet file of rowCount rows
// and returns their paths.
func writeDecodeFixtures(b *testing.B, rowCount int) (string, string) {
	b.Helper()

	dir := b.TempDir()
	scalarPath := filepath.Join(dir, "scalar.parquet")
	scalars := make([]benchScalarRow, rowCount)
	for i := range scalars {
		scalars[i] = benchScalarRow{
			Name: fmt.Sprintf("name-%d", i), Email: fmt.Sprintf("user%d@example.com", i),
			ID: int64(i), Score: float64(i) * 1.5, Active: i%2 == 0,
		}
	}
	writeParquetRows(b, scalarPath, scalars)

	mapPath := filepath.Join(dir, "map.parquet")
	maps := make([]benchMapRow, rowCount)
	for i := range maps {
		maps[i] = benchMapRow{
			Name: fmt.Sprintf("name-%d", i), ID: int64(i),
			Attributes: map[string]string{"region": "eu", "tier": "gold", "plan": fmt.Sprintf("p%d", i%7)},
		}
	}
	writeParquetRows(b, mapPath, maps)

	return scalarPath, mapPath
}

// decodeAllBench decodes the whole source batch by batch once per benchmark iteration, checking
// the row count each time.
func decodeAllBench(b *testing.B, cfg options.Config, src options.Source, batch []record.Record, rowCount int) {
	b.Helper()

	b.ReportAllocs()
	for b.Loop() {
		dec, err := parquetio.NewDecoder(cfg, src)
		if err != nil {
			b.Fatal(err)
		}
		rows := 0
		for {
			n, decErr := dec.DecodeNext(context.Background(), batch)
			rows += n
			if errors.Is(decErr, io.EOF) {
				break
			}
			if decErr != nil {
				b.Fatal(decErr)
			}
		}
		if rows != rowCount {
			b.Fatalf("decoded %d rows, want %d", rows, rowCount)
		}
		if err = dec.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
