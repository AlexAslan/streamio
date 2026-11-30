package jsonio_test

import (
	"testing"

	"github.com/AlexAslan/streamio/internal/jsonio"
	"github.com/AlexAslan/streamio/record"
)

// BenchmarkObjectDecoder_Decode measures one reused decoder refilling one reused record, the shape
// the generic path drives per line.
func BenchmarkObjectDecoder_Decode(b *testing.B) {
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
			name: "escaped",
			line: `{"id":1,"msg":"line1\nline2 \"quoted\" caf\u00e9","path":"C:\\temp\\x"}`,
		},
		{
			name: "nested",
			line: `{"id":1,"user":{"name":"bob","tags":["a","b","c"],"geo":{"lat":1.5,"lon":2.5}},` +
				`"events":[{"t":"click","n":1},{"t":"view","n":2}]}`,
		},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			dec := jsonio.NewObjectDecoder()
			doc := []byte(tc.line)
			var rec record.Record

			b.SetBytes(int64(len(doc)))
			b.ReportAllocs()

			for b.Loop() {
				var err error
				if rec, err = dec.Decode(rec, doc); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
