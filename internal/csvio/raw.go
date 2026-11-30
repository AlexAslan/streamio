package csvio

import (
	"bufio"
	"context"
	"errors"
	"io"

	"github.com/AlexAslan/streamio/internal/formatio"
	"github.com/AlexAslan/streamio/internal/options"
	"github.com/AlexAslan/streamio/internal/pool"
)

// rawSource streams a CSV/TSV source's own data rows to the sink, one document per row. It
// implements formatio.RawSource.
type rawSource struct {
	s *sharedState
}

// NewRawSource opens src for raw passthrough: each dispatched document is one row's raw bytes.
// NewRawSource does not take ownership of src.Reader; the caller closes it, if it needs closing,
// once done with the returned source.
//
//nolint:ireturn // formatio.RawSource is the constructor type streamio's format registry stores.
func NewRawSource(cfg options.Config, src options.Source) (formatio.RawSource, error) {
	s, err := openShared(cfg, src, cfg.OutputFormat)
	if err != nil {
		return nil, err
	}
	return &rawSource{s: s}, nil
}

// Close is a no-op: rawSource does not own src.Reader.
func (r *rawSource) Close() error {
	return nil
}

// DecodeRaw claims byte-range chunks from the shared queue until none remain or ctx is cancelled.
func (r *rawSource) DecodeRaw(ctx context.Context, out chan<- [][]byte, stats *pool.DecodeStats) error {
	var br *bufio.Reader // this call's read buffer, reused across every chunk it claims.

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		idx, start, ok := r.s.claimChunk()
		if !ok {
			return nil
		}

		var err error
		if br, err = r.decodeChunk(ctx, idx, start, br, out, stats); err != nil {
			return err
		}
	}
}

// decodeChunk streams every row of one claimed chunk to out in fixed-size batches, returning the
// (possibly newly allocated) read buffer for the caller to reuse on its next chunk.
func (r *rawSource) decodeChunk(
	ctx context.Context,
	chunkIdx, chunkStart int64,
	reuse *bufio.Reader,
	out chan<- [][]byte,
	stats *pool.DecodeStats,
) (*bufio.Reader, error) {
	lines, err := r.s.openChunk(chunkIdx, chunkStart, reuse)
	if err != nil {
		return reuse, err
	}
	br := lines.br

	batch := make([][]byte, 0, r.s.batchSize)
	for {
		line, lineErr := lines.next()
		if errors.Is(lineErr, io.EOF) {
			return br, r.flush(ctx, batch, out, stats)
		}
		if lineErr != nil {
			return br, lineErr
		}

		row := make([]byte, len(line))
		copy(row, line)
		batch = append(batch, row)

		if len(batch) >= r.s.batchSize {
			if err = r.flush(ctx, batch, out, stats); err != nil {
				return br, err
			}
			batch = make([][]byte, 0, r.s.batchSize)
		}
	}
}

// flush sends batch to out, recording its size, unless batch is empty.
func (r *rawSource) flush(
	ctx context.Context,
	batch [][]byte,
	out chan<- [][]byte,
	stats *pool.DecodeStats,
) error {
	if len(batch) == 0 {
		return nil
	}
	stats.Records.Add(int64(len(batch)))

	select {
	case out <- batch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
