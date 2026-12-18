// Package csvio owns streamio's CSV and TSV support: one package for both, since they differ only
// in field delimiter.
//
// A CSV field has no type of its own, so every decoded field is record.KindBytes rather than
// sniffed as a number or bool.
package csvio

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"sync/atomic"

	"github.com/AlexAslan/streamio/internal/options"
	"github.com/AlexAslan/streamio/internal/streamsplit"
)

// defaultDelimiter is used when cfg.CSV.Delimiter is unset and the format itself doesn't say
// otherwise (comma, for plain CSV).
const defaultDelimiter = ','

// tsvDelimiter is TSV's own default, used when the caller asked for FormatTSV and didn't set an
// explicit delimiter.
const tsvDelimiter = '\t'

// delimiterFor resolves the rune a decoder or encoder should split or join fields on: whatever the
// caller set explicitly, or the format's own default otherwise.
func delimiterFor(cfg options.Config, format options.OutputFormat) rune {
	if cfg.CSV.Delimiter != 0 {
		return cfg.CSV.Delimiter
	}
	if format == options.FormatTSV {
		return tsvDelimiter
	}
	return defaultDelimiter
}

// sharedState is read-only once built (aside from its atomics) and shared by every decode worker,
// mirroring jsonio's sharedState — the two packages split a file into byte-range chunks the same
// way, differing only in what a chunk's rows decode into.
type sharedState struct {
	f              io.ReaderAt
	feed           *streamsplit.Splitter
	pending        atomic.Pointer[streamsplit.Chunk]
	name           string
	header         []string
	size           int64
	nextChunk      atomic.Int64
	bodyStart      int64
	readBufferSize int
	batchSize      int
	chunkSize      int
	headerOnce     sync.Once
	delimiter      rune
	hasHeader      bool
}

// openShared reads src's header row when cfg.CSV.HasHeader says there is one, and builds the state
// every decode worker shares.
func openShared(cfg options.Config, src options.Source, format options.OutputFormat) (*sharedState, error) {
	s := &sharedState{
		f:         src.Reader,
		name:      src.Name,
		size:      src.Size,
		delimiter: delimiterFor(cfg, format),
		hasHeader: cfg.CSV.HasHeader,
		batchSize: cfg.Run.BatchSize,
		chunkSize: cfg.ChunkSizeFor(src.Size),
	}
	// A buffer larger than a chunk is never filled, and every worker holds one.
	s.readBufferSize = min(cfg.Run.ReadBufferSize, s.chunkSize)

	if stream, ok := streamsplit.From(src.Reader); ok {
		return s.openStreamed(cfg, src, stream)
	}

	if cfg.CSV.HasHeader {
		header, headerEnd, headerErr := readHeaderLine(src.Reader, s.delimiter)
		if headerErr != nil {
			return nil, headerErr
		}
		s.header = header
		s.bodyStart = headerEnd
	}

	if cfg.Logger != nil {
		cfg.Logger.Printf("csv file %s, size: %d bytes, delimiter: %q, header: %v",
			src.Name, src.Size, s.delimiter, cfg.CSV.HasHeader)
	}

	return s, nil
}

// openStreamed sets s up to read src as a stream of row-aligned chunks. The header, if there is one, is the first
// row of the stream; the rest of the chunk it came in is the first chunk of rows.
func (s *sharedState) openStreamed(cfg options.Config, src options.Source, stream io.Reader) (*sharedState, error) {
	s.chunkSize = cfg.StreamChunkSize()
	s.readBufferSize = min(cfg.Run.ReadBufferSize, s.chunkSize)
	s.feed = streamsplit.New(stream, streamsplit.Config{Name: src.Name, ChunkSize: s.chunkSize, QuoteAware: true})

	if cfg.CSV.HasHeader {
		first, err := s.feed.Next(context.Background())
		if err != nil {
			return nil, fmt.Errorf("csv header: %w", err)
		}
		r := csv.NewReader(bytes.NewReader(first.Data))
		r.Comma = s.delimiter
		r.FieldsPerRecord = -1
		names, err := r.Read()
		if err != nil {
			first.Release()
			return nil, fmt.Errorf("csv header: %w", err)
		}
		s.header = names
		first.Data = first.Data[r.InputOffset():]
		if len(first.Data) == 0 {
			first.Release()
		} else {
			s.pending.Store(first)
		}
	}

	if cfg.Logger != nil {
		cfg.Logger.Printf("csv stream %s, delimiter: %q, header: %v", src.Name, s.delimiter, cfg.CSV.HasHeader)
	}
	return s, nil
}

// nextFeedChunk returns the next row-aligned chunk of a streamed input and its index, or false once the stream is
// spent. The first call returns what is left of the chunk the header was read from.
func (s *sharedState) nextFeedChunk(ctx context.Context) (*streamsplit.Chunk, int64, bool, error) {
	c := s.pending.Swap(nil)
	if c == nil {
		var err error
		if c, err = s.feed.Next(ctx); err != nil {
			if errors.Is(err, io.EOF) {
				return nil, 0, false, nil
			}
			return nil, 0, false, fmt.Errorf("csv %s: %w", s.name, err)
		}
	}
	return c, s.nextChunk.Add(1) - 1, true, nil
}

// claimChunk claims the next unclaimed chunk from the shared queue, returning its index and start
// offset relative to the file's data region (past any header line). The bool is false once the
// file is exhausted.
func (s *sharedState) claimChunk() (int64, int64, bool) {
	idx := s.nextChunk.Add(1) - 1
	start := s.bodyStart + idx*int64(s.chunkSize)
	return idx, start, start < s.size
}

// openChunkReader returns a reader over the shared file positioned at a resolved line boundary for
// chunk chunkIdx, plus the number of bytes read past chunkStart while resolving that boundary. The
// reader extends all the way to EOF, not just to this chunk's nominal chunkSize: the caller (a
// csv.Reader wrapping this) reads exactly one full row past chunkSize when the last row in range
// straddles the boundary, rather than truncating it — see recordDecoder's own doc for why that
// overrun can never collide with the next chunk's own boundary resolution.
//
// Mirrors jsonio's own boundary resolution: chunk 0 starts exactly at the data region's start
// (chunkStart == s.bodyStart, never mid-line), and every later chunk starts wherever claimChunk put
// it, which can land mid-row, so it skips forward to the next physical line.
//
// This scan is by physical newline, not by row: it cannot tell a literal newline inside a quoted
// field apart from a real row terminator, so a chunk boundary landing inside a multi-line quoted
// field is misresolved — the same limitation record_decoder.go's predecessor had (see git history),
// carried forward rather than fixed by this change. Fixing it correctly requires knowing whether a
// given byte offset falls inside an open quote, which cannot be answered by scanning locally around
// that offset (an arbitrarily large quoted field earlier in the chunk can make the local answer
// wrong): it needs quote parity tracked from a known-safe start (the header, or file start), i.e.
// effectively sequential work proportional to file size — which would defeat chunked parallelism
// for exactly the files that need it most. This is called out here as a known, unresolved
// correctness gap for CSV/TSV files containing quoted newlines run with more than one decode
// worker, not silently accepted: WithParallelWorkers(1) reads the whole file through one
// csv.Reader and has no such limitation, since there is only ever one boundary (the start of the
// file, never mid-quote).
//
// Verified (TestNewDecoder_QuotedNewlineAtChunkBoundaryErrors, internal/csvio/record_decoder_test.go)
// that landing a boundary inside a quoted newline fails safely: the chunk that starts mid-quote
// hands encoding/csv a stream that looks like an unterminated quoted field, which csv.Reader
// rejects with a parse error rather than silently returning misaligned or corrupted rows. This gap
// is a "run WithParallelWorkers(1) for such files, or expect a decode error" limitation, not a
// silent-data-corruption risk.
func (s *sharedState) openChunkReader(
	chunkIdx, chunkStart int64,
	reuse *bufio.Reader,
) (*bufio.Reader, int64, error) {
	if chunkIdx == 0 {
		sr := io.NewSectionReader(s.f, chunkStart, s.size-chunkStart)
		return s.readerOver(reuse, sr, s.size-chunkStart), 0, nil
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

// readHeaderLine reads the file's first logical CSV record as the header's column names, returning
// the names and the byte offset just past that record. This is a one-shot, once-per-file read, not
// the per-row hot path record_decoder.go optimizes, so driving a real csv.Reader directly over the
// file (rather than a throwaway physical-line read) costs nothing worth avoiding — and is required
// for correctness: a header is a logical record like any other row and may legally contain a quoted
// newline (e.g. `"first\nname",id`), which a physical-line read would either truncate mid-quote or
// leave bodyStart misresolved partway through the header. InputOffset() reports the byte offset
// just past the most recently completed row, the same technique record_decoder.go's csvRowReader
// uses to bound a chunk, so it gives bodyStart exactly, however many physical lines the header
// record actually spans.
func readHeaderLine(f io.ReaderAt, delimiter rune) ([]string, int64, error) {
	sr := io.NewSectionReader(f, 0, math.MaxInt64)
	r := csv.NewReader(sr)
	r.Comma = delimiter
	r.FieldsPerRecord = -1

	names, err := r.Read()
	if err != nil {
		return nil, 0, fmt.Errorf("csv header: %w", err)
	}
	return names, r.InputOffset(), nil
}
