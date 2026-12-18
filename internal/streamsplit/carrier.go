package streamsplit

import (
	"errors"
	"io"
)

// ErrStreamOnly is returned when a decoder reads a streamed input at a place only a file could serve.
var ErrStreamOnly = errors.New("streamio: a streamed input has no random access")

// Carrier is the Reader of a Source whose data is a stream. It serves the first bytes to a format sniff, and hands
// the stream itself to a decoder that knows how to read one (see From).
type Carrier struct {
	// R is the whole decompressed stream, from byte 0.
	R io.Reader
	// Head is a copy of the first bytes of R.
	Head []byte
}

// ReadAt serves bytes from Head only.
func (c *Carrier) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 || off > int64(len(c.Head)) {
		return 0, ErrStreamOnly
	}
	n := copy(p, c.Head[off:])
	if n < len(p) {
		// The sniff reads the head, which is the whole of what it can see: a short read is the end of it.
		return n, io.EOF
	}
	return n, nil
}

// From returns the stream behind r, when r is a Carrier.
func From(r io.ReaderAt) (io.Reader, bool) {
	c, ok := r.(*Carrier)
	if !ok {
		return nil, false
	}
	return c.R, true
}
