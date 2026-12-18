// Package decompress turns a compressed source (gzip, zstd, bzip2, xz, LZ4, Snappy, or Brotli)
// into the sized, randomly-addressable options.Source every format's decoder needs.
package decompress

import (
	"bytes"
	"compress/bzip2"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
	"github.com/ulikunitz/xz"

	"github.com/AlexAslan/streamio/internal/options"
	"github.com/AlexAslan/streamio/internal/sniff"
	"github.com/AlexAslan/streamio/internal/streamsplit"
)

// DefaultMemoryLimit is how many decompressed bytes Open keeps in memory before spooling to disk.
const DefaultMemoryLimit = 64 << 20

// UnknownSize is the Size of a streamed Source, whose length is not known until the stream ends. It is large, not
// zero, so code that sizes chunks from it still picks its defaults.
const UnknownSize = int64(math.MaxInt / 2)

// ErrTooLarge is returned when a compressed input expands past the configured size cap.
var ErrTooLarge = errors.New("streamio: decompressed input exceeds the configured size limit")

// ErrNotCompressed is returned when asked to decompress with CompressionNone or CompressionAuto.
var ErrNotCompressed = errors.New("streamio: no decompression codec selected")

// Limits bounds what Open may hold. A zero field means the default (MemoryLimit) or no cap
// (MaxSize).
type Limits struct {
	// Stream is asked, with the first decompressed bytes, whether the input may be read as a stream. A true answer
	// streams it whatever its size; a nil Stream or a false answer keeps it in memory, or spools it to a temp file
	// past MemoryLimit. Only OpenStreaming uses it.
	Stream func(head []byte) bool
	// MemoryLimit is the decompressed size above which Open spools to a temp file.
	MemoryLimit int64
	// MaxSize is the decompressed size above which Open fails with ErrTooLarge.
	MaxSize int64
}

// NewReader wraps r in a streaming decoder for c. The caller closes the returned reader.
func NewReader(r io.Reader, c options.Compression) (io.ReadCloser, error) {
	switch c {
	case options.CompressionGzip:
		zr, err := gzip.NewReader(r)
		if err != nil {
			return nil, fmt.Errorf("opening gzip stream: %w", err)
		}
		return zr, nil
	case options.CompressionZstd:
		zr, err := zstd.NewReader(r, zstd.WithDecoderConcurrency(1))
		if err != nil {
			return nil, fmt.Errorf("opening zstd stream: %w", err)
		}
		return zstdReadCloser{zr}, nil
	case options.CompressionBzip2:
		return io.NopCloser(bzip2.NewReader(r)), nil
	case options.CompressionLZ4:
		return io.NopCloser(lz4.NewReader(r)), nil
	case options.CompressionSnappy:
		return io.NopCloser(snappy.NewReader(r)), nil
	case options.CompressionBrotli:
		return io.NopCloser(brotli.NewReader(r)), nil
	case options.CompressionXZ:
		xr, err := xz.NewReader(r)
		if err != nil {
			return nil, fmt.Errorf("opening xz stream: %w", err)
		}
		return io.NopCloser(xr), nil
	case options.CompressionAuto, options.CompressionNone:
		return nil, ErrNotCompressed
	default:
		return nil, fmt.Errorf("%w: %q", ErrNotCompressed, string(c))
	}
}

// zstdReadCloser adapts zstd.Decoder, whose Close returns nothing, to io.ReadCloser.
type zstdReadCloser struct{ *zstd.Decoder }

func (z zstdReadCloser) Close() error {
	z.Decoder.Close()
	return nil
}

// Open fully decompresses src and returns a Source over the result, plus a function releasing it.
//
// Small results stay in memory; larger ones spool to a temp file, which the returned function
// removes. Either way every decoder keeps its random access, so chunked parallel decoding is
// unaffected by the input having been compressed.
func Open(
	ctx context.Context,
	src options.Source,
	c options.Compression,
	lim Limits,
) (options.Source, func() error, error) {
	lim.Stream = nil
	out, release, _, err := OpenStreaming(ctx, src, c, lim)
	return out, release, err
}

// OpenStreaming is Open, except that an input which lim.Stream accepts, judged by its first bytes, is not buffered
// or spooled at all: the returned Source reads the decompressor as it goes, and streamed is true. Such a Source can
// be read from front to back only (see streamsplit.Carrier), so only a decoder that reads a stream can take it.
func OpenStreaming(
	ctx context.Context,
	src options.Source,
	c options.Compression,
	lim Limits,
) (options.Source, func() error, bool, error) {
	zr, err := NewReader(io.NewSectionReader(src.Reader, 0, src.Size), c)
	if err != nil {
		return options.Source{}, nil, false, fmt.Errorf("%s: %w", src.Name, err)
	}
	closeZR := true
	defer func() {
		if closeZR {
			_ = zr.Close()
		}
	}()

	memLimit := lim.MemoryLimit
	if memLimit <= 0 {
		memLimit = DefaultMemoryLimit
	}

	var in io.Reader = &ctxReader{ctx: ctx, r: zr}
	if lim.MaxSize > 0 {
		in = &capReader{r: in, left: lim.MaxSize}
	}

	// The first bytes say whether the input can be read as a stream; if so, nothing more is buffered.
	var mem bytes.Buffer
	if lim.Stream != nil {
		if _, copyErr := io.CopyN(&mem, in, sniff.HeadSize); copyErr != nil && !errors.Is(copyErr, io.EOF) {
			return options.Source{}, nil, false, fmt.Errorf("decompressing %s: %w", src.Name, copyErr)
		}
		if lim.Stream(mem.Bytes()) {
			closeZR = false
			head := bytes.Clone(mem.Bytes())
			carrier := &streamsplit.Carrier{R: io.MultiReader(&mem, in), Head: head}
			return options.Source{Reader: carrier, Size: UnknownSize, Name: src.Name}, zr.Close, true, nil
		}
	}

	// One byte past the limit tells "fits in memory" from "needs spooling" without a second read.
	if _, copyErr := io.Copy(&mem, io.LimitReader(in, memLimit+1-int64(mem.Len()))); copyErr != nil {
		return options.Source{}, nil, false, fmt.Errorf("decompressing %s: %w", src.Name, copyErr)
	}
	if int64(mem.Len()) <= memLimit {
		return options.Source{
			Reader: bytes.NewReader(mem.Bytes()),
			Size:   int64(mem.Len()),
			Name:   src.Name,
		}, func() error { return nil }, false, nil
	}

	if lim.Stream != nil && lim.Stream(mem.Bytes()[:min(mem.Len(), sniff.HeadSize)]) {
		closeZR = false
		head := bytes.Clone(mem.Bytes()[:min(mem.Len(), sniff.HeadSize)])
		carrier := &streamsplit.Carrier{R: io.MultiReader(&mem, in), Head: head}
		return options.Source{Reader: carrier, Size: UnknownSize, Name: src.Name}, zr.Close, true, nil
	}

	spooled, rel, spoolErr := spool(&mem, in, src.Name)
	return spooled, rel, false, spoolErr
}

// spool writes head followed by the rest of in to a temp file and returns it as a Source.
func spool(head *bytes.Buffer, in io.Reader, name string) (options.Source, func() error, error) {
	f, err := os.CreateTemp("", "streamio-decompressed-*")
	if err != nil {
		return options.Source{}, nil, fmt.Errorf("creating spool file for %s: %w", name, err)
	}
	cleanup := func() error {
		closeErr := f.Close()
		if rmErr := os.Remove(f.Name()); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return rmErr
		}
		return closeErr
	}

	n, err := io.Copy(f, io.MultiReader(head, in))
	if err != nil {
		_ = cleanup()
		return options.Source{}, nil, fmt.Errorf("decompressing %s: %w", name, err)
	}
	return options.Source{Reader: f, Size: n, Name: name}, cleanup, nil
}

// ctxReader fails reads once ctx is cancelled, so a huge decompression stops promptly.
type ctxReader struct {
	ctx context.Context //nolint:containedctx // A reader has no other way to see cancellation.
	r   io.Reader
}

func (c *ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

// capReader fails with ErrTooLarge once more than left bytes have been read.
type capReader struct {
	r    io.Reader
	left int64
}

func (c *capReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.left -= int64(n)
	if c.left < 0 {
		return n, ErrTooLarge
	}
	return n, err
}
