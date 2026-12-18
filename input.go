package streamio

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/AlexAslan/streamio/internal/decompress"
	"github.com/AlexAslan/streamio/internal/options"
	"github.com/AlexAslan/streamio/internal/sniff"
)

// Compression names the stream compression wrapped around an input file.
type Compression = options.Compression

const (
	// CompressionAuto detects the compression from the file's leading bytes.
	CompressionAuto = options.CompressionAuto
	// CompressionNone reads the file as-is.
	CompressionNone = options.CompressionNone
	// CompressionGzip reads the file as a gzip stream.
	CompressionGzip = options.CompressionGzip
	// CompressionZstd reads the file as a Zstandard stream.
	CompressionZstd = options.CompressionZstd
	// CompressionBzip2 reads the file as a bzip2 stream.
	CompressionBzip2 = options.CompressionBzip2
	// CompressionXZ reads the file as an xz stream.
	CompressionXZ = options.CompressionXZ
	// CompressionLZ4 reads the file as an LZ4 frame stream.
	CompressionLZ4 = options.CompressionLZ4
	// CompressionSnappy reads the file as a framed Snappy stream.
	CompressionSnappy = options.CompressionSnappy
	// CompressionBrotli reads the file as a Brotli stream; never auto-detected from contents.
	CompressionBrotli = options.CompressionBrotli
)

// ErrUnknownFormat is returned when an input's contents match no supported format and its
// extension offers no hint either.
var ErrUnknownFormat = sniff.ErrUnknownFormat

// ErrDecompressedTooLarge is returned when a compressed input expands past WithMaxDecompressedSize.
var ErrDecompressedTooLarge = decompress.ErrTooLarge

// DetectFormat returns src's format from its contents, seeing through compression.
// The name's extension is only consulted when the contents leave the answer open.
func DetectFormat(src Source) (Format, error) {
	return sniffSource(src)
}

// sniffSource reads src's leading bytes (decompressing only that much) and reports its format.
func sniffSource(src Source) (Format, error) {
	head, err := readHead(src.Reader, src.Size)
	if err != nil {
		return "", err
	}

	comp := sniff.Detect(head, src.Name)

	name := src.Name
	if comp != CompressionNone {
		zr, zerr := decompress.NewReader(io.NewSectionReader(src.Reader, 0, src.Size), comp)
		if zerr != nil {
			return "", fmt.Errorf("%s: %w", src.Name, zerr)
		}
		defer zr.Close()

		head = make([]byte, sniff.HeadSize)
		n, rerr := io.ReadFull(zr, head)
		if rerr != nil && !errors.Is(rerr, io.EOF) && !errors.Is(rerr, io.ErrUnexpectedEOF) {
			return "", fmt.Errorf("decompressing %s: %w", src.Name, rerr)
		}
		head = head[:n]
		name, _ = sniff.StripCompressionExt(name)
	}

	format, err := sniffFormat(head, name)
	if err != nil {
		return "", fmt.Errorf("%s: %w", src.Name, err)
	}
	return format, nil
}

// sniffFormat decides head's format, using name's extension only as a tiebreaker.
func sniffFormat(head []byte, name string) (Format, error) {
	hint, _ := sniff.FormatFromExt(name)
	return sniff.Format(head, hint)
}

// readHead reads up to sniff.HeadSize bytes from the start of r.
func readHead(r io.ReaderAt, size int64) ([]byte, error) {
	head := make([]byte, min(size, sniff.HeadSize))
	n, err := r.ReadAt(head, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("reading input header: %w", err)
	}
	return head[:n], nil
}

// openInput resolves src's compression and format into cfg, decompressing src when needed. The
// returned function releases whatever that took and is always safe to call.
func openInput(ctx context.Context, src Source, cfg *options.Config) (Source, func() error, error) {
	noop := func() error { return nil }

	head, err := readHead(src.Reader, src.Size)
	if err != nil {
		return Source{}, noop, err
	}
	comp := cfg.InputCompression
	if comp == CompressionAuto {
		comp = sniff.Detect(head, src.Name)
	}

	release := noop
	name := src.Name
	streamed := false
	if comp != CompressionNone {
		name, _ = sniff.StripCompressionExt(src.Name)
		dsrc, rel, wasStreamed, derr := decompress.OpenStreaming(ctx, src, comp, decompress.Limits{
			MaxSize: cfg.MaxDecompressedSize, MemoryLimit: cfg.DecompressMemoryLimit,
			Stream: func(head []byte) bool { return !cfg.NoStreaming && streamable(head, name, cfg.InputFormat) },
		})
		if derr != nil {
			return Source{}, noop, derr
		}
		dsrc.Name = name
		src, release, streamed = dsrc, rel, wasStreamed
	}
	if streamed {
		streamOneChunk(cfg)
	}

	if cfg.InputFormat != "" {
		return guardUnlessStreamed(src, streamed), release, nil
	}

	head, err = readHead(src.Reader, src.Size)
	if err != nil {
		_ = release()
		return Source{}, noop, err
	}
	format, err := sniffFormat(head, name)
	if err != nil {
		_ = release()
		return Source{}, noop, fmt.Errorf("%s: %w", src.Name, err)
	}
	if hint, ok := sniff.FormatFromExt(name); ok && hint != format && cfg.Logger != nil {
		cfg.Logger.Printf("streamio: %s has a %s extension but %s contents; reading it as %s",
			src.Name, hint, format, format)
	}
	cfg.InputFormat = format
	return guardUnlessStreamed(src, streamed), release, nil
}

// streamable reports whether a compressed input whose decompressed data starts with head may be read as a stream:
// NDJSON, CSV and TSV are read from front to back; Parquet and Arrow IPC need random access and are spooled.
func streamable(head []byte, name string, explicit Format) bool {
	format := explicit
	if format == "" {
		var err error
		if format, err = sniffFormat(head, name); err != nil {
			return false
		}
	}
	return format == FormatJSON || format == FormatCSV || format == FormatTSV
}

// streamOneChunk configures cfg to read a streamed input with one worker and one chunk, which is how the chunked
// NDJSON, CSV and TSV decoders read a source from front to back: the one chunk covers the whole (unknown) size.
func streamOneChunk(cfg *options.Config) {
	cfg.Run.Workers = 1
	cfg.NDJSON.ChunkSize, cfg.NDJSON.ChunkSizeSet = int(decompress.UnknownSize), true
}

// guardUnlessStreamed is guardSize for a source of known size. A streamed source has no size to check, and
// reports a truncated stream itself.
func guardUnlessStreamed(src Source, streamed bool) Source {
	if streamed {
		return src
	}
	return guardSize(src)
}

// guardSize returns src with a reader that fails a read ending before src.Size, so a source that
// stops early (a dropped connection, a file truncated while being read) is reported as such rather
// than as a malformed row.
func guardSize(src Source) Source {
	src.Reader = &sizeGuard{r: src.Reader, size: src.Size, name: src.Name}
	return src
}

// sizeGuard is the io.ReaderAt that guardSize installs.
type sizeGuard struct {
	r    io.ReaderAt
	name string
	size int64
}

// ReadAt reads from the wrapped source and turns a short read inside the declared size into
// io.ErrUnexpectedEOF naming the source.
func (g *sizeGuard) ReadAt(p []byte, off int64) (int, error) {
	n, err := g.r.ReadAt(p, off)
	if want := min(int64(len(p)), g.size-off); off >= 0 && int64(n) < want && (err == nil || errors.Is(err, io.EOF)) {
		return n, fmt.Errorf("%s: source ended at byte %d of %d: %w", g.name, off+int64(n), g.size, io.ErrUnexpectedEOF)
	}
	return n, err //nolint:wrapcheck // the guard is transparent; callers see the source's own error
}
