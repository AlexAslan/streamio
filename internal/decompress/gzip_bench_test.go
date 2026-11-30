package decompress_test

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/AlexAslan/streamio/internal/decompress"
	"github.com/AlexAslan/streamio/internal/options"
)

// BenchmarkNewReader_Gzip measures streaming a gzip-compressed NDJSON file back out, which is the
// serial step that runs before any decoding on a compressed input.
func BenchmarkNewReader_Gzip(b *testing.B) {
	var raw strings.Builder
	for i := range 150000 {
		fmt.Fprintf(&raw, `{"id":%d,"name":"user-%d","email":"user%d@example.com","city":"Athens","score":%d.5}`+"\n",
			i, i, i, i%100)
	}

	var compressed bytes.Buffer
	zw := gzip.NewWriter(&compressed)
	if _, err := zw.Write([]byte(raw.String())); err != nil {
		b.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		b.Fatal(err)
	}

	b.SetBytes(int64(raw.Len()))
	b.ReportAllocs()

	for b.Loop() {
		zr, err := decompress.NewReader(bytes.NewReader(compressed.Bytes()), options.CompressionGzip)
		if err != nil {
			b.Fatal(err)
		}
		if _, err = io.Copy(io.Discard, zr); err != nil {
			b.Fatal(err)
		}
		if err = zr.Close(); err != nil {
			b.Fatal(err)
		}
	}
}
