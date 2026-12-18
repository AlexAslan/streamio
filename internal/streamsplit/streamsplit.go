// Package streamsplit cuts a stream of text rows into chunks that each end on a row boundary, so a stream can be
// decoded by several workers the way a file is.
package streamsplit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
)

// DefaultMaxRow is the longest single row (or quoted field) a Splitter will buffer before giving up.
const DefaultMaxRow = 256 << 20

// firstChunk is the size of the first chunk. Later ones double up to Config.ChunkSize, so the first rows are
// delivered after a short read instead of a whole chunk.
const firstChunk = 256 << 10

// maxRamp bounds the shift in the chunk-size ramp.
const maxRamp = 16

// growFactor is how much a buffer grows by when a row does not fit, and the largest buffer worth keeping.
const growFactor = 2

// maxEmptyReads is how many reads in a row may return nothing before the stream is treated as stuck.
const maxEmptyReads = 100

// ErrRowTooLong is returned when one row is longer than the Splitter's limit.
var ErrRowTooLong = errors.New("streamio: a row is longer than the streamed-input limit")

// Config sets how a Splitter cuts its stream.
type Config struct {
	// Name labels errors, usually the input's name.
	Name string
	// ChunkSize is the target chunk size in bytes. A chunk is longer when one row is.
	ChunkSize int
	// MaxRow is the longest row to buffer; 0 means DefaultMaxRow.
	MaxRow int
	// QuoteAware makes a row end only at a newline outside double quotes, as CSV and TSV need.
	QuoteAware bool
}

// Splitter reads a stream and hands out row-aligned chunks. It is safe for concurrent use: each call to Next gives
// one caller the next chunk.
type Splitter struct {
	pool sync.Pool
	r    io.Reader
	// err is the stream's end or failure, once it has happened.
	err error
	// turn is a one-slot semaphore, a lock a waiting caller can give up on when its context ends.
	turn  chan struct{}
	name  string
	carry []byte
	cfg   Config
	// chunks counts the chunks handed out, to ramp their size.
	chunks int
}

// Chunk is a run of whole rows. Its Data is valid until Release.
type Chunk struct {
	s    *Splitter
	buf  *[]byte
	Data []byte
}

// New returns a Splitter over r.
func New(r io.Reader, cfg Config) *Splitter {
	cfg.ChunkSize = max(cfg.ChunkSize, 1)
	if cfg.MaxRow <= 0 {
		cfg.MaxRow = DefaultMaxRow
	}
	return &Splitter{r: r, cfg: cfg, name: cfg.Name, turn: make(chan struct{}, 1)}
}

// Release gives the chunk's buffer back for reuse. Data must not be used afterwards.
func (c *Chunk) Release() {
	if c == nil || c.buf == nil {
		return
	}
	// A buffer that grew for one huge row is dropped instead of kept.
	if cap(*c.buf) <= growFactor*c.s.cfg.ChunkSize {
		c.s.pool.Put(c.buf)
	}
	c.buf, c.Data = nil, nil
}

// Next returns the next chunk, or io.EOF after the last one. When the stream fails, the rows read before the failure
// come first as a chunk, then every later call returns the error. A caller waiting its turn behind a slow read
// returns ctx's error when ctx ends; the read itself is not interrupted.
func (s *Splitter) Next(ctx context.Context) (*Chunk, error) {
	select {
	case s.turn <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err() //nolint:wrapcheck // the caller's own cancellation, passed through
	}
	defer func() { <-s.turn }()

	if s.err != nil && len(s.carry) == 0 {
		return nil, s.err
	}

	bp, _ := s.pool.Get().(*[]byte)
	if bp == nil {
		b := make([]byte, 0, s.cfg.ChunkSize)
		bp = &b
	}
	buf := (*bp)[:0]
	buf = append(buf, s.carry...)
	s.carry = s.carry[:0]
	target := min(s.cfg.ChunkSize, firstChunk<<min(s.chunks, maxRamp))
	s.chunks++

	for {
		if s.err == nil && len(buf) < target {
			buf = s.readUntil(buf, target)
		}

		if s.err != nil {
			// The stream ended or failed: everything that is a whole row goes out, then the error.
			end := len(buf)
			if !errors.Is(s.err, io.EOF) {
				end = s.boundary(buf)
			}
			if end == 0 {
				*bp = buf
				(&Chunk{s: s, buf: bp}).Release()
				return nil, s.err
			}
			*bp = buf
			return &Chunk{s: s, buf: bp, Data: buf[:end]}, nil
		}

		if cut := s.boundary(buf); cut > 0 {
			s.carry = append(s.carry[:0], buf[cut:]...)
			*bp = buf
			return &Chunk{s: s, buf: bp, Data: buf[:cut]}, nil
		}

		// No row ends in the buffer yet: one row, or one open quote, is longer than the chunk.
		if len(buf) >= s.cfg.MaxRow {
			s.err = fmt.Errorf("%s: %w (limit %d bytes)", s.name, ErrRowTooLong, s.cfg.MaxRow)
			continue
		}
		buf = s.grow(buf)
	}
}

// grow doubles buf's room, reading more of the stream into it.
func (s *Splitter) grow(buf []byte) []byte {
	return s.readUntil(buf, min(max(len(buf)*growFactor, s.cfg.ChunkSize*growFactor), s.cfg.MaxRow))
}

// readUntil reads into buf until it is target bytes long or the stream ends; the end is recorded in s.err.
func (s *Splitter) readUntil(buf []byte, target int) []byte {
	if cap(buf) < target {
		bigger := make([]byte, len(buf), target)
		copy(bigger, buf)
		buf = bigger
	}

	empty := 0
	for len(buf) < target {
		n, err := s.r.Read(buf[len(buf):target])
		buf = buf[:len(buf)+n]
		switch {
		case err != nil:
			s.err = err
			if !errors.Is(err, io.EOF) {
				s.err = fmt.Errorf("decompressing %s: %w", s.name, err)
			}
			return buf
		case n == 0:
			if empty++; empty >= maxEmptyReads {
				s.err = fmt.Errorf("decompressing %s: %w", s.name, io.ErrNoProgress)
				return buf
			}
		default:
			empty = 0
		}
	}
	return buf
}

// boundary returns how many leading bytes of buf are whole rows: the offset just past the last row-ending newline,
// or 0 when no row ends in buf.
func (s *Splitter) boundary(buf []byte) int {
	if !s.cfg.QuoteAware {
		return bytes.LastIndexByte(buf, '\n') + 1
	}

	// buf starts at a row start, so quotes are balanced before it. A newline ends a row only when an even number of
	// quotes precede it (an escaped "" counts twice). Walk back from the end, tracking the parity of buf[:pos].
	odd := bytes.Count(buf, []byte{'"'})&1 == 1
	pos := len(buf)
	for pos > 0 {
		i := bytes.LastIndexByte(buf[:pos], '\n')
		if i < 0 {
			return 0
		}
		if bytes.Count(buf[i+1:pos], []byte{'"'})&1 == 1 {
			odd = !odd
		}
		if !odd {
			return i + 1
		}
		pos = i
	}
	return 0
}
