package profile_test

import (
	"fmt"
	"testing"

	"github.com/AlexAslan/streamio/internal/profile"
	"github.com/AlexAslan/streamio/record"
)

// benchBatch builds one batch of rows over a few columns with very different cardinalities: a
// handful of values, a few thousand, and a distinct value per row.
func benchBatch(rows int) []record.Record {
	batch := make([]record.Record, rows)
	for i := range batch {
		batch[i] = record.Record{
			{Name: "country", Value: record.Bytes([]byte(fmt.Sprintf("C%02d", i%50)))},
			{Name: "city", Value: record.Bytes([]byte(fmt.Sprintf("city-%d", i%5000)))},
			{Name: "email", Value: record.Bytes([]byte(fmt.Sprintf("user%d@example.com", i)))},
			{Name: "score", Value: record.Int64(int64(i%1000), record.SemanticNone)},
			{Name: "id", Value: record.Int64(int64(i), record.SemanticNone)},
		}
	}
	return batch
}

// BenchmarkCollector_Consume counts five columns of mixed cardinality, with a distinct limit low
// enough that the unique columns turn approximate partway through.
func BenchmarkCollector_Consume(b *testing.B) {
	const rows = 100_000
	batch := benchBatch(rows)

	for _, limit := range []int{rows * 2, 10_000} {
		b.Run(fmt.Sprintf("limit=%d", limit), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				set := profile.NewSet(profile.Config{MaxDistinct: limit})
				c, err := set.NewCollector()
				if err != nil {
					b.Fatal(err)
				}
				if err = c.Consume(batch); err != nil {
					b.Fatal(err)
				}
				_ = set.Merge()
			}
			b.ReportMetric(float64(rows), "rows/op")
		})
	}
}
