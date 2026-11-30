package jsonio

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/AlexAslan/streamio/internal/pool"
)

// chunkDecoder decodes a disjoint share of s's byte-range chunks, claimed from its shared queue.
// One is built per decode worker by rawSource.DecodeRaw, which owns and drives it.
type chunkDecoder struct {
	s  *sharedState
	rb *recordBatcher

	// br is this worker's read buffer, reused across every chunk it claims.
	br *bufio.Reader
}

// Decode claims chunk indices from the shared queue until none remain or ctx is cancelled.
func (d *chunkDecoder) Decode(ctx context.Context, out chan<- [][]byte, stats *pool.DecodeStats) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		chunkIdx, chunkStart, ok := d.s.claimChunk()
		if !ok {
			return nil
		}

		if err := d.processChunk(ctx, chunkIdx, chunkStart, out, stats); err != nil {
			return fmt.Errorf("ndjson %s: chunk %d: %w", d.s.name, chunkIdx, err)
		}
	}
}

// processChunk positions a reader at a resolved line boundary for chunk chunkIdx and reads its body.
func (d *chunkDecoder) processChunk(
	ctx context.Context,
	chunkIdx, chunkStart int64,
	out chan<- [][]byte,
	stats *pool.DecodeStats,
) error {
	lines, err := d.s.openChunk(chunkIdx, chunkStart, d.br)
	if err != nil {
		return err
	}
	d.br = lines.br

	return d.s.readChunkBody(ctx, lines, d.rb, out, stats)
}

// openChunkReader returns a reader over the shared file positioned at a resolved line boundary
// for chunk chunkIdx, plus the number of bytes read past chunkStart while resolving that
// boundary. A non-nil reuse is repointed at the chunk instead of allocating a new buffer.
func (s *sharedState) openChunkReader(
	chunkIdx, chunkStart int64,
	reuse *bufio.Reader,
) (*bufio.Reader, int64, error) {
	if chunkIdx == 0 {
		sr := io.NewSectionReader(s.f, 0, s.size)
		return s.readerOver(reuse, sr, s.size), 0, nil
	}

	sr := io.NewSectionReader(s.f, chunkStart-1, s.size-(chunkStart-1))
	br := s.readerOver(reuse, sr, s.size-(chunkStart-1))

	first, err := br.ReadByte()
	if err != nil {
		return nil, 0, err
	}
	if first == '\n' {
		return br, 0, nil
	}

	discarded, err := br.ReadBytes('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, 0, err
	}

	return br, int64(len(discarded)), nil
}

// readerOver returns reuse repointed at sr, or a new reader sized to min(readBufferSize, length).
func (s *sharedState) readerOver(reuse *bufio.Reader, sr io.Reader, length int64) *bufio.Reader {
	if reuse != nil {
		reuse.Reset(sr)
		return reuse
	}

	return bufio.NewReaderSize(sr, int(min(int64(s.readBufferSize), length)))
}

// readChunkBody batches the lines of one chunk into rb (see recordBatcher), enqueuing them for a
// dispatch worker as each batch fills and once the chunk runs out.
func (s *sharedState) readChunkBody(
	ctx context.Context,
	lines *chunkLines,
	rb *recordBatcher,
	out chan<- [][]byte,
	stats *pool.DecodeStats,
) error {
	for {
		line, err := lines.next()
		if errors.Is(err, io.EOF) {
			return s.flushLines(ctx, rb, out, stats)
		}
		if err != nil {
			return err
		}

		if err = s.addLine(ctx, rb, line, out, stats); err != nil {
			return err
		}
	}
}
