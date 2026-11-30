//nolint:testpackage // uses the unexported recordDecoder wiring.
package jsonio

import (
	"testing"

	"github.com/AlexAslan/streamio/record"
)

// newBatchDecoder returns an ObjectDecoder wired the way recordDecoder wires it, plus the function
// that ends a batch.
func newBatchDecoder() (*ObjectDecoder, func()) {
	rd := &recordDecoder{json: NewObjectDecoder()}
	rd.wireScratch()
	return rd.json, rd.BeginBatch
}

// BenchmarkObjectDecoder_DecodeBatched measures decoding in the shape the pool drives: many lines
// per batch into reused records, with the batch scratch reset between batches.
func BenchmarkObjectDecoder_DecodeBatched(b *testing.B) {
	const batchSize = 512

	cases := []struct {
		name string
		line string
	}{
		{
			name: "flat",
			line: `{"id":123456,"name":"alice smith","email":"alice@example.com","active":true,` +
				`"score":98.6,"city":"Athens","note":null}`,
		},
		{
			name: "nested",
			line: `{"id":1,"user":{"name":"bob","tags":["a","b","c"],"geo":{"lat":1.5,"lon":2.5}},` +
				`"events":[{"t":"click","n":1},{"t":"view","n":2}]}`,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			dec, beginBatch := newBatchDecoder()
			doc := []byte(tc.line)
			batch := make([]record.Record, batchSize)

			b.SetBytes(int64(len(doc)))
			b.ReportAllocs()

			i := 0
			for b.Loop() {
				if i%batchSize == 0 {
					beginBatch()
				}
				var err error
				if batch[i%batchSize], err = dec.Decode(batch[i%batchSize], doc); err != nil {
					b.Fatal(err)
				}
				i++
			}
		})
	}
}
