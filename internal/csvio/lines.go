package csvio

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
)

// chunkLines iterates the physical lines belonging to one claimed byte-range chunk. It is used only
// by raw passthrough (raw.go), which copies each dispatched row's bytes verbatim without parsing
// them as CSV; record decoding (record_decoder.go) instead drives a persistent *csv.Reader
// directly, since real CSV parsing needs encoding/csv's own row tokenizing, not a physical-newline
// split.
//
// Splitting on physical newlines is an approximation for CSV: a quoted field containing a raw
// newline will not split correctly across a chunk boundary under multiple workers. This is an
// accepted limitation for raw passthrough specifically — a CSV→CSV raw-passthrough run reproduces
// the input's own bytes exactly (each dispatched line keeps its original terminator, and a blank
// line is never dropped), so a row that happens to get split across two dispatched raw documents is
// still those same bytes concatenated back in order; it only matters if something in between
// re-parses each dispatched item as a standalone row, which raw passthrough's own contract never
// promises. A single-worker run has no such restriction, since it reads the whole file through
// encoding/csv in one pass.
type chunkLines struct {
	br *bufio.Reader

	// release gives the chunk's buffer back once its last line has been read; nil for a chunk of a file.
	release func()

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

// nextChunkLines claims the next chunk and opens an iterator over its physical lines, with the chunk's index. An
// error is already labelled with the input's name. The bool is false once the input is exhausted.
func (s *sharedState) nextChunkLines(ctx context.Context, reuse *bufio.Reader) (*chunkLines, int64, bool, error) {
	if s.feed != nil {
		c, idx, ok, err := s.nextFeedChunk(ctx)
		if !ok || err != nil {
			return nil, idx, false, err
		}
		br := s.readerOver(reuse, bytes.NewReader(c.Data), int64(len(c.Data)))
		return &chunkLines{br: br, chunkSize: int64(len(c.Data)), isLast: true, release: c.Release}, idx, true, nil
	}

	idx, start, ok := s.claimChunk()
	if !ok {
		return nil, 0, false, nil
	}
	lines, err := s.openChunk(idx, start, reuse)
	if err != nil {
		return nil, idx, false, fmt.Errorf("csv %s: chunk %d: %w", s.name, idx, err)
	}
	return lines, idx, true, nil
}

// next returns this chunk's next physical line, including its original line ending exactly as read
// (so the raw-passthrough contract of reproducing the input's own bytes actually holds when
// dispatched lines are concatenated back to back with no separator of their own — see
// cmd/streamio/writer.go's fileWriter), or io.EOF once the chunk is done. A blank line is a real line and is
// returned as-is, not skipped: dropping it would itself be a loss of the original bytes. The
// returned slice is freshly allocated per line by bufio and is the caller's.
func (c *chunkLines) next() ([]byte, error) {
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
		if len(raw) == 0 {
			c.finish()
			return nil, io.EOF
		}
	}
	return raw, nil
}
