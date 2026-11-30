package jsonio_test

import (
	"testing"

	"github.com/AlexAslan/streamio/internal/jsonio"
	"github.com/AlexAslan/streamio/internal/options"
	"github.com/AlexAslan/streamio/record"
)

// benchRecords builds n records of the given shape, which is what a decoder hands the encoder.
func benchRecords(n int, nested bool) []record.Record {
	batch := make([]record.Record, n)
	for i := range batch {
		rec := record.Record{}.
			Append("id", record.Int64(int64(i), record.SemanticNone)).
			Append("name", record.Bytes([]byte("alice smith"))).
			Append("email", record.Bytes([]byte("alice@example.com"))).
			Append("active", record.Bool(true)).
			Append("score", record.Float64(98.6)).
			Append("ratio", record.Float32(0.25)).
			Append("born", record.Int64(19000, record.SemanticDate)).
			Append("seen", record.Int64(1_700_000_000_000, record.SemanticTimestampMillis)).
			Append("big", record.Int64(int64(i), record.SemanticUnsigned)).
			Append("note", record.Null())
		if nested {
			rec = rec.
				Append("user", record.Map(record.Record{}.
					Append("name", record.Bytes([]byte("bob"))).
					Append("tags", record.List([]record.Value{
						record.Bytes([]byte("a")), record.Bytes([]byte("b")),
					})))).
				Append("events", record.List([]record.Value{
					record.Map(record.Record{}.Append("n", record.Int64(1, record.SemanticNone))),
				}))
		}
		batch[i] = rec
	}
	return batch
}

// BenchmarkEncoder_EncodeBatch measures rendering one batch of records as JSON documents.
func BenchmarkEncoder_EncodeBatch(b *testing.B) {
	for _, tc := range []struct {
		name   string
		nested bool
	}{{"flat", false}, {"nested", true}} {
		b.Run(tc.name, func(b *testing.B) {
			enc, err := jsonio.NewEncoder(options.Config{})
			if err != nil {
				b.Fatal(err)
			}
			batch := benchRecords(256, tc.nested)

			docs, err := enc.EncodeBatch(batch)
			if err != nil {
				b.Fatal(err)
			}
			var bytesPerBatch int64
			for _, d := range docs {
				bytesPerBatch += int64(len(d))
			}
			b.SetBytes(bytesPerBatch)
			b.ReportAllocs()

			for b.Loop() {
				if _, err = enc.EncodeBatch(batch); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
