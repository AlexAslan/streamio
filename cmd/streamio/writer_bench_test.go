package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// BenchmarkFileWriter_Compressed measures writing documents through a compressing fileWriter, once per
// writable codec, and reports the compressed size, so a faster codec that compresses worse shows up too.
func BenchmarkFileWriter_Compressed(b *testing.B) {
	const docs = 150000

	lines := distinctLines(docs)

	for _, codec := range []string{"gzip", "zstd", "xz", "lz4", "snappy", "brotli"} {
		b.Run(codec, func(b *testing.B) {
			size := benchWriteCompressed(b, codec, lines)
			b.ReportMetric(float64(size), "out-bytes")
		})
	}
}

// distinctLines returns n NDJSON lines that each differ, with pseudo-random fields, so the output
// size reflects a real compression ratio rather than a few lines repeated.
func distinctLines(n int) [][]byte {
	cities := []string{"Athens", "Berlin", "Lisbon", "Oslo", "Madrid", "Vienna", "Dublin", "Prague"}
	lines := make([][]byte, n)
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
	return lines
}

// benchWriteCompressed writes every line through a fileWriter using codec, once per benchmark
// iteration, and returns the size of the compressed file.
func benchWriteCompressed(b *testing.B, codec string, lines [][]byte) int64 {
	b.Helper()

	path := filepath.Join(b.TempDir(), "out."+codec)
	var size int64

	b.ReportAllocs()
	for b.Loop() {
		w, err := newFileWriter(path, codec)
		if err != nil {
			b.Fatal(err)
		}
		for _, line := range lines {
			if err = w.write(context.Background(), line); err != nil {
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
	return size
}
