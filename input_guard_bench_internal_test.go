package streamio

import (
	"bytes"
	"testing"
)

// BenchmarkSizeGuard_ReadAt compares reading through the size guard with reading the source directly.
func BenchmarkSizeGuard_ReadAt(b *testing.B) {
	data := make([]byte, 1<<20)
	buf := make([]byte, 4096)

	b.Run("direct", func(b *testing.B) {
		r := bytes.NewReader(data)
		b.ReportAllocs()
		for i := 0; b.Loop(); i++ {
			if _, err := r.ReadAt(buf, int64(i%250)*4096); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("guarded", func(b *testing.B) {
		src := guardSize(Source{Reader: bytes.NewReader(data), Size: int64(len(data)), Name: "x"})
		b.ReportAllocs()
		for i := 0; b.Loop(); i++ {
			if _, err := src.Reader.ReadAt(buf, int64(i%250)*4096); err != nil {
				b.Fatal(err)
			}
		}
	})
}
