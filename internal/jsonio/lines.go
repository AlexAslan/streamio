package jsonio

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
)

// chunkLines iterates the non-empty lines belonging to one claimed byte-range chunk, shared by raw
// passthrough and the record decoder so both resolve chunk boundaries identically.
//
// A chunk owns every line that starts within it, plus the one crossing its end.
type chunkLines struct {
	br *bufio.Reader

	// release gives the chunk's buffer back once its last line has been read; nil for a chunk of a file.
	release func()

	// spill assembles a line longer than the read buffer for nextBorrowed.
	spill []byte

	// bytesRead counts from the chunk's start, including the bytes the boundary resolution
	// consumed before the first line of this chunk's body.
	bytesRead int64

	// chunkSize is the point past which this chunk stops claiming new lines.
	chunkSize int64

	// isLast marks the chunk covering the end of the file, which reads to EOF rather than to
	// chunkSize.
	isLast bool

	// eof records that the underlying reader is spent, so a later call doesn't read again.
	eof bool
}

// openChunk resolves chunk chunkIdx, starting at chunkStart, onto a line boundary and returns an
// iterator over the lines it owns. A non-nil reuse is the caller's read buffer to recycle.
func (s *sharedState) openChunk(chunkIdx, chunkStart int64, reuse *bufio.Reader) (*chunkLines, error) {
	br, boundaryBytesRead, err := s.openChunkReader(chunkIdx, chunkStart, reuse)
	if err != nil {
		return nil, err
	}

	return &chunkLines{
		br:        br,
		bytesRead: boundaryBytesRead,
		chunkSize: int64(s.chunkSize),
		isLast:    chunkStart+int64(s.chunkSize) >= s.size,
	}, nil
}

// finish releases the chunk's buffer, once.
func (c *chunkLines) finish() {
	if c.release != nil {
		c.release()
		c.release = nil
	}
}

// nextChunkLines claims the next chunk and opens an iterator over its lines, with the chunk's index. An error is
// already labelled with the input's name. The
// bool is false once the input is exhausted. A streamed input hands over the next row-aligned chunk instead of a
// byte range, so there is no boundary to resolve and the chunk is read to its end.
func (s *sharedState) nextChunkLines(ctx context.Context, reuse *bufio.Reader) (*chunkLines, int64, bool, error) {
	if s.feed != nil {
		c, err := s.feed.Next(ctx)
		if errors.Is(err, io.EOF) {
			return nil, 0, false, nil
		}
		if err != nil {
			return nil, 0, false, fmt.Errorf("ndjson %s: %w", s.name, err)
		}
		idx := s.nextChunk.Add(1) - 1
		br := s.readerOver(reuse, bytes.NewReader(c.Data), int64(len(c.Data)))
		return &chunkLines{br: br, chunkSize: int64(len(c.Data)), isLast: true, release: c.Release}, idx, true, nil
	}

	idx, start, ok := s.claimChunk()
	if !ok {
		return nil, 0, false, nil
	}
	lines, err := s.openChunk(idx, start, reuse)
	if err != nil {
		return nil, idx, false, fmt.Errorf("ndjson %s: chunk %d: %w", s.name, idx, err)
	}
	return lines, idx, true, nil
}

// next returns this chunk's next non-empty line, stripped of its line ending, or io.EOF once the
// chunk is done.
func (c *chunkLines) next() ([]byte, error) {
	for {
		if c.eof || (c.bytesRead >= c.chunkSize && !c.isLast) {
			c.finish()
			return nil, io.EOF
		}

		raw, err := c.br.ReadBytes('\n')
		c.bytesRead += int64(len(raw))
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		if errors.Is(err, io.EOF) {
			c.eof = true
		}

		if line := bytes.TrimRight(raw, "\r\n"); len(line) > 0 {
			return line, nil
		}
	}
}

// nextBorrowed is next without the per-line copy: the returned line aliases the read buffer, so it
// is only valid until the following call. The record decoder uses it because it consumes each line
// before asking for the next; raw passthrough must keep using next, since it retains its lines.
func (c *chunkLines) nextBorrowed() ([]byte, error) {
	for {
		if c.eof || (c.bytesRead >= c.chunkSize && !c.isLast) {
			c.finish()
			return nil, io.EOF
		}

		raw, err := c.br.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			raw, err = c.readLongLine(raw)
		}
		c.bytesRead += int64(len(raw))
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		if errors.Is(err, io.EOF) {
			c.eof = true
		}

		if line := trimLineEnding(raw); len(line) > 0 {
			return line, nil
		}
	}
}

// readLongLine finishes a line that overflowed the read buffer, starting from the part already
// read, by gathering the rest into c.spill.
func (c *chunkLines) readLongLine(head []byte) ([]byte, error) {
	c.spill = append(c.spill[:0], head...)
	for {
		part, err := c.br.ReadSlice('\n')
		c.spill = append(c.spill, part...)
		if !errors.Is(err, bufio.ErrBufferFull) {
			return c.spill, err
		}
	}
}

// trimLineEnding strips any trailing carriage returns and newlines from b.
func trimLineEnding(b []byte) []byte {
	for len(b) > 0 && (b[len(b)-1] == '\n' || b[len(b)-1] == '\r') {
		b = b[:len(b)-1]
	}
	return b
}

// claimChunk claims the next unclaimed chunk from the shared queue, returning its index and start
// offset. The bool is false once the file is exhausted.
func (s *sharedState) claimChunk() (int64, int64, bool) {
	idx := s.nextChunk.Add(1) - 1
	start := idx * int64(s.chunkSize)
	return idx, start, start < s.size
}
