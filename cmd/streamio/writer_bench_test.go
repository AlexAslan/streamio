package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// BenchmarkFileWriter_Compressed measures writing documents through a compressing fileWriter and
// reports the compressed size, so a faster codec that compresses worse shows up too.
func BenchmarkFileWriter_Compressed(b *testing.B) {
	const docs = 150000

	// Every line is distinct, with pseudo-random fields, so the output size reflects a real
	// ratio rather than a few lines repeated.
	cities := []string{"Athens", "Berlin", "Lisbon", "Oslo", "Madrid", "Vienna", "Dublin", "Prague"}
	lines := make([][]byte, docs)
	state := uint64(88172645463325252)
	next := func() uint64 {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		return state
	}
	for i := range lines {
		r := next()
		lines[i] = fmt.Appendf(nil,
			`{"id":%d,"name":"user-%x","email":"%x@example.com","city":"%s","score":%d.%d,"token":"%016x"}`+"\n",
			i, r%100000, r>>20, cities[r%8], r%1000, r>>40%100, next())
	}

	for _, codec := range []string{"gzip", "zstd"} {
		b.Run(codec, func(b *testing.B) {
			path := filepath.Join(b.TempDir(), "out."+codec)
			var size int64

			b.ReportAllocs()
			for b.Loop() {
				w, err := newFileWriter(path, codec)
				if err != nil {
					b.Fatal(err)
				}
				for i := range docs {
					if err = w.write(context.Background(), lines[i]); err != nil {
						b.Fatal(err)
					}
				}
				if err = w.close(); err != nil {
					b.Fatal(err)
				}

				info, statErr := os.Stat(path)
				if statErr != nil {
					b.Fatal(statErr)
				}
				size = info.Size()
			}
			b.ReportMetric(float64(size), "out-bytes")
		})
	}
}
