package rangeio

import (
	"context"
	"errors"
	"fmt"
	"io"
)

var (
	errNotImplemented = errors.New("rangeio: not implemented yet")
	errNilReader      = errors.New("rangeio: nil RangeReader")
	errNegativeSize   = errors.New("rangeio: object size must not be negative")
)

// Info describes the object a ReaderAt reads.
type Info struct {
	// Name is the display name used in errors and logs; build it with Redact.
	Name string
	// Version is the object's ETag or generation, empty when the store has none.
	Version string
	// Size is the object's length in bytes.
	Size int64
}

// RangeReader fetches byte ranges of one object.
type RangeReader interface {
	// ReadRange returns length bytes starting at off, and must fail with ErrVersionChanged if the
	// object is no longer the one the reader was opened for.
	ReadRange(ctx context.Context, off, length int64) (io.ReadCloser, error)
}

// Stats counts what a ReaderAt has fetched so far.
type Stats struct {
	Requests  int64
	Bytes     int64
	Retries   int64
	CacheHits int64
}

// ReaderAt reads an object through a block cache and is safe for concurrent use.
type ReaderAt struct {
	rr     RangeReader
	cancel context.CancelFunc
	// ctx is kept because io.ReaderAt's ReadAt has no context parameter; Close cancels it.
	ctx  context.Context //nolint:containedctx // see the comment above
	info Info
	cfg  config
}

var _ io.ReaderAt = (*ReaderAt)(nil)

// New returns a ReaderAt over the object that rr reads; ctx bounds every fetch until Close.
func New(ctx context.Context, info Info, rr RangeReader, opts ...Option) (*ReaderAt, error) {
	if rr == nil {
		return nil, errNilReader
	}
	if info.Size < 0 {
		return nil, fmt.Errorf("%w: %s", errNegativeSize, info.Name)
	}

	cfg := defaultConfig()
	for _, opt := range opts {
		if err := opt(&cfg); err != nil {
			return nil, err
		}
	}

	// A ReaderAt has no context parameter on ReadAt, so the one given here is kept until Close.
	ctx, cancel := context.WithCancel(ctx)
	return &ReaderAt{rr: rr, ctx: ctx, cancel: cancel, info: info, cfg: cfg}, nil
}

// ReadAt reads len(p) bytes at off, returning io.EOF only when the read passes the object's end.
func (r *ReaderAt) ReadAt(_ []byte, _ int64) (int, error) {
	return 0, errNotImplemented
}

// Size returns the object's length in bytes.
func (r *ReaderAt) Size() int64 { return r.info.Size }

// Stats returns what the ReaderAt has fetched so far.
func (r *ReaderAt) Stats() Stats { return Stats{} }

// Close cancels any fetch in flight and releases the cache.
func (r *ReaderAt) Close() error {
	r.cancel()
	return nil
}
