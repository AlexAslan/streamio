package decompress

import (
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
)

// UnknownSize is the Size of a streamed Source, whose length is not known until the stream ends. It is also the
// chunk size the decoders are given, so the whole stream is one chunk; half of MaxInt keeps the chunk arithmetic
// (a CSV body starts after its header, so chunk 1 begins at header + chunk size) from overflowing.
const UnknownSize = int64(math.MaxInt / 2)

// headWindow is how many leading bytes a ForwardReader keeps, so a reader that looks at the start of the input
// (the format sniff, a CSV header) can go back to it once.
const headWindow = 1 << 20

// ErrOutOfOrder is returned when a streamed input is read at an offset it has already moved past.
var ErrOutOfOrder = errors.New("streamio: a streamed input can only be read from front to back")

var errNegativeOffset = errors.New("negative offset")

// skipChunk is how many bytes skip discards at a time.
const skipChunk = 32 << 10

// ForwardReader is an io.ReaderAt over a stream: it serves reads at or after the current position, and the first
// headWindow bytes again.
type ForwardReader struct {
	r    io.Reader
	err  error
	name string
	head []byte
	pos  int64
	mu   sync.Mutex
}

// NewForwardReader wraps r; name labels read errors.
func NewForwardReader(r io.Reader, name string) *ForwardReader {
	return &ForwardReader{r: r, name: name}
}

// ReadAt reads len(p) bytes at off. Bytes behind the current position are served only from the head window.
func (f *ForwardReader) ReadAt(p []byte, off int64) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if off < 0 {
		return 0, fmt.Errorf("%s: %w %d", f.name, errNegativeOffset, off)
	}

	n := 0
	if off < f.pos {
		if off >= int64(len(f.head)) {
			return 0, fmt.Errorf("%s: read at byte %d, past byte %d: %w", f.name, off, f.pos, ErrOutOfOrder)
		}
		n = copy(p, f.head[off:])
		if n == len(p) {
			return n, nil
		}
		if int64(len(f.head)) < f.pos {
			return n, fmt.Errorf("%s: read at byte %d, past byte %d: %w", f.name, off, f.pos, ErrOutOfOrder)
		}
		off += int64(n)
	}

	if off > f.pos {
		if err := f.skip(off - f.pos); err != nil {
			return n, err
		}
	}

	m, err := f.fill(p[n:])
	return n + m, err
}

// skip discards count bytes of the stream.
func (f *ForwardReader) skip(count int64) error {
	buf := make([]byte, min(count, skipChunk))
	for count > 0 {
		m, err := f.fill(buf[:min(count, int64(len(buf)))])
		count -= int64(m)
		if err != nil {
			return err
		}
	}
	return nil
}

// fill reads from the stream until p is full or the stream ends, keeping the head window. Only io.EOF is a clean
// end: a truncated stream reports io.ErrUnexpectedEOF (or its own error) and stays an error.
func (f *ForwardReader) fill(p []byte) (int, error) {
	if f.err != nil {
		return 0, f.err
	}

	n := 0
	var err error
	for n < len(p) && err == nil {
		var m int
		m, err = f.r.Read(p[n:])
		n += m
	}
	if f.pos < headWindow {
		f.head = append(f.head, p[:min(int64(n), headWindow-f.pos)]...)
	}
	f.pos += int64(n)

	switch {
	case err == nil:
		return n, nil
	case errors.Is(err, io.EOF):
		f.err = io.EOF
		return n, io.EOF
	default:
		f.err = fmt.Errorf("decompressing %s: %w", f.name, err)
		return n, f.err
	}
}
