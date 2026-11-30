package csvio_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/AlexAslan/streamio/internal/csvio"
	"github.com/AlexAslan/streamio/internal/formatio"
	"github.com/AlexAslan/streamio/record"
)

// BenchmarkRecordDecoder_DecodeAll measures decoding a whole CSV file into records, batch by
// batch, calling BeginBatch before each batch the way the pool does.
func BenchmarkRecordDecoder_DecodeAll(b *testing.B) {
	const rowCount, batchSize = 20000, 512

	var sb strings.Builder
	sb.WriteString("id,name,email,city,score,active\n")
	for i := range rowCount {
		fmt.Fprintf(&sb, "%d,name-%d,user%d@example.com,Athens,%d.5,%t\n", i, i, i, i%100, i%2 == 0)
	}
	src := openSource(b, writeCSVFile(b, sb.String()))
	cfg := newConfig(1, 0, ',', true)
	batch := make([]record.Record, batchSize)

	b.SetBytes(int64(sb.Len()))
	b.ReportAllocs()

	for b.Loop() {
		dec, err := csvio.NewDecoder(cfg, src)
		if err != nil {
			b.Fatal(err)
		}
		starter, _ := dec.(formatio.BatchStarter)

		rows := 0
		for {
			if starter != nil {
				starter.BeginBatch()
			}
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
	b.ReportMetric(rowCount, "rows/op")
}
