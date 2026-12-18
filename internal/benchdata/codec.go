// Package benchdata builds the inputs the benchmarks (and the tests that share their fixtures) read, so every
// benchmark measures the same data.
package benchdata

import (
	"bytes"
	"io"
	"testing"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
	"github.com/ulikunitz/xz"
)

// Codec is one compression format a fixture can be written in.
type Codec struct {
	// Write wraps w in the codec's compressing writer.
	Write func(io.Writer) (io.WriteCloser, error)
	// Ext is the file extension that names the codec, dot included.
	Ext string
}

// Codecs returns every supported codec, keyed by name.
func Codecs() map[string]Codec {
	return map[string]Codec{
		"gzip": {Ext: ".gz", Write: func(w io.Writer) (io.WriteCloser, error) { return gzip.NewWriter(w), nil }},
		"zstd": {Ext: ".zst", Write: func(w io.Writer) (io.WriteCloser, error) { return zstd.NewWriter(w) }},
		"xz":   {Ext: ".xz", Write: func(w io.Writer) (io.WriteCloser, error) { return xz.NewWriter(w) }},
		"lz4":  {Ext: ".lz4", Write: func(w io.Writer) (io.WriteCloser, error) { return lz4.NewWriter(w), nil }},
		"snappy": {Ext: ".sz", Write: func(w io.Writer) (io.WriteCloser, error) {
			return snappy.NewBufferedWriter(w), nil
		}},
		"brotli": {Ext: ".br", Write: func(w io.Writer) (io.WriteCloser, error) { return brotli.NewWriter(w), nil }},
	}
}

// Compress returns data compressed with c.
func Compress(tb testing.TB, c Codec, data string) []byte {
	tb.Helper()

	var b bytes.Buffer
	w, err := c.Write(&b)
	if err != nil {
		tb.Fatalf("opening %s writer: %v", c.Ext, err)
	}
	if _, err = io.WriteString(w, data); err != nil {
		tb.Fatalf("compressing: %v", err)
	}
	if err = w.Close(); err != nil {
		tb.Fatalf("closing compressor: %v", err)
	}
	return b.Bytes()
}
