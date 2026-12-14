package rangeio

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"sync/atomic"
)

var (
	errNilReader      = errors.New("rangeio: nil RangeReader")
	errNegativeSize   = errors.New("rangeio: object size must not be negative")
	errNegativeOffset = errors.New("rangeio: negative offset")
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

// block is one fixed-size slice of the object, fetched once and shared by every reader that needs it.
type block struct {
	// done is closed when the fetch ends; err and data are only read after that.
	done chan struct{}
	err  error
	elem *list.Element
	buf  *[]byte
	data []byte
	idx  int64
	// pins counts the reads using the block; a pinned block is never evicted. Guarded by ReaderAt.mu.
	pins int
}

// ReaderAt reads an object through a block cache and is safe for concurrent use.
type ReaderAt struct {
	rr     RangeReader
	cancel context.CancelCauseFunc
	// ctx is kept because io.ReaderAt's ReadAt has no context parameter; Close cancels it.
	ctx    context.Context //nolint:containedctx // see the comment above
	blocks map[int64]*block
	lru    *list.List
	pool   sync.Pool
	info   Info
	cfg    config

	wg        sync.WaitGroup
	requests  atomic.Int64
	fetched   atomic.Int64
	cacheHits atomic.Int64

	blockSize int64
	maxBytes  int64
	used      int64
	maxBlocks int
	mu        sync.Mutex
	closed    bool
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

	// An object smaller than one block is fetched whole, so no buffer is bigger than the object.
	blockSize := min(int64(cfg.blockSize), max(info.Size, 1))
	maxBytes := int64(math.MaxInt64)
	if cfg.memoryLimit > 0 {
		maxBytes = cfg.memoryLimit
	}

	ctx, cancel := context.WithCancelCause(ctx)
	r := &ReaderAt{
		rr:        rr,
		ctx:       ctx,
		cancel:    cancel,
		blocks:    map[int64]*block{},
		lru:       list.New(),
		info:      info,
		cfg:       cfg,
		blockSize: blockSize,
		maxBytes:  maxBytes,
		maxBlocks: cfg.maxBlocks(),
	}
	r.pool.New = func() any {
		buf := make([]byte, blockSize)
		return &buf
	}
	return r, nil
}

// ReadAt reads len(p) bytes at off, returning io.EOF only when the read passes the object's end.
func (r *ReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errNegativeOffset
	}
	size := r.info.Size
	if off >= size {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}

	remaining := size - off
	want := min(int64(len(p)), remaining)
	end := off + want
	first, last := off/r.blockSize, (end-1)/r.blockSize

	// Blocks are claimed a few ahead of the one being copied, so a read that spans several of them
	// fetches them concurrently without pinning more than window blocks at a time.
	window := int64(r.cfg.readAhead) + 1
	held := make([]*block, 0, window)
	next := first
	var n int
	var err error

	for k := first; k <= last && err == nil; k++ {
		for ; next <= min(k+window-1, last); next++ {
			held = append(held, r.acquire(next))
		}
		blk := held[0]
		held = held[1:]

		var data []byte
		if data, err = r.wait(blk); err == nil {
			start := k * r.blockSize
			lo, hi := max(off, start)-start, min(end, start+int64(len(data)))-start
			n += copy(p[n:], data[lo:hi])
		}
		r.release(blk)
	}
	for _, blk := range held {
		r.release(blk)
	}

	if err != nil {
		return n, err
	}
	if want < int64(len(p)) {
		return n, io.EOF
	}
	return n, nil
}

// Size returns the object's length in bytes.
func (r *ReaderAt) Size() int64 { return r.info.Size }

// Stats returns what the ReaderAt has fetched so far.
func (r *ReaderAt) Stats() Stats {
	return Stats{
		Requests:  r.requests.Load(),
		Bytes:     r.fetched.Load(),
		CacheHits: r.cacheHits.Load(),
	}
}

// Close cancels any fetch in flight, waits for it to stop, and releases the cache.
func (r *ReaderAt) Close() error {
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()

	r.cancel(ErrClosed)
	r.wg.Wait()

	r.mu.Lock()
	defer r.mu.Unlock()
	for _, blk := range r.blocks {
		if blk.pins == 0 {
			r.freeLocked(blk)
		}
	}
	clear(r.blocks)
	r.lru.Init()
	r.used = 0
	return nil
}

// acquire pins the block with index idx, starting its fetch if no read has asked for it yet.
func (r *ReaderAt) acquire(idx int64) *block {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		failed := &block{err: ErrClosed, done: make(chan struct{}), pins: 1}
		close(failed.done)
		return failed
	}

	if blk, ok := r.blocks[idx]; ok {
		if blk.elem != nil {
			r.lru.Remove(blk.elem)
			blk.elem = nil
		}
		blk.pins++
		r.cacheHits.Add(1)
		return blk
	}

	length := min(r.blockSize, r.info.Size-idx*r.blockSize)
	buf, _ := r.pool.Get().(*[]byte)
	blk := &block{idx: idx, pins: 1, done: make(chan struct{}), buf: buf, data: (*buf)[:length]}
	r.blocks[idx] = blk
	r.used += length
	r.evictLocked()

	r.wg.Go(func() { r.fetch(blk) })
	return blk
}

// wait blocks until blk has been fetched or the reader is closed.
func (r *ReaderAt) wait(blk *block) ([]byte, error) {
	select {
	case <-blk.done:
	default:
		select {
		case <-blk.done:
		case <-r.ctx.Done():
			return nil, context.Cause(r.ctx)
		}
	}
	if blk.err != nil {
		return nil, blk.err
	}
	return blk.data, nil
}

// release drops one pin, and makes the block evictable once nothing is reading it.
func (r *ReaderAt) release(blk *block) {
	r.mu.Lock()
	defer r.mu.Unlock()

	blk.pins--
	if blk.pins > 0 {
		return
	}
	if blk.err != nil || r.closed || r.blocks[blk.idx] != blk {
		r.freeLocked(blk)
		return
	}
	blk.elem = r.lru.PushFront(blk)
	r.evictLocked()
}

// evictLocked drops the least recently used unpinned blocks until the cache is within its limits.
// Pinned and in-flight blocks are never dropped, so the limits are soft while reads are in progress.
func (r *ReaderAt) evictLocked() {
	for (len(r.blocks) > r.maxBlocks || r.used > r.maxBytes) && r.lru.Len() > 0 {
		oldest, _ := r.lru.Remove(r.lru.Back()).(*block)
		oldest.elem = nil
		delete(r.blocks, oldest.idx)
		r.used -= int64(len(oldest.data))
		r.freeLocked(oldest)
	}
}

// freeLocked returns the block's buffer to the pool.
func (r *ReaderAt) freeLocked(blk *block) {
	if blk.buf != nil {
		r.pool.Put(blk.buf)
		blk.buf, blk.data = nil, nil
	}
}

// fetch reads the block's bytes from the object and wakes everything waiting for it.
func (r *ReaderAt) fetch(blk *block) {
	err := r.fetchInto(blk)

	r.mu.Lock()
	if err != nil {
		blk.err = err
		// A failed block is not cached, so the next read asks for it again.
		if r.blocks[blk.idx] == blk {
			delete(r.blocks, blk.idx)
			r.used -= int64(len(blk.data))
		}
	}
	r.mu.Unlock()
	close(blk.done)
}

// fetchInto fills blk.data with one range request and checks that the whole range arrived.
func (r *ReaderAt) fetchInto(blk *block) error {
	off, length := blk.idx*r.blockSize, int64(len(blk.data))
	fail := func(err error) error {
		var reqErr *RequestError
		if errors.As(err, &reqErr) {
			return err
		}
		// A fetch cut short because the reader was closed or its context ended reports why.
		if r.ctx.Err() != nil {
			err = context.Cause(r.ctx)
		}
		return &RequestError{Op: "read", Name: r.info.Name, Off: off, Len: length, Err: err}
	}

	r.requests.Add(1)
	body, err := r.rr.ReadRange(r.ctx, off, length)
	if err != nil {
		return fail(err)
	}
	defer body.Close()

	n, err := io.ReadFull(body, blk.data)
	r.fetched.Add(int64(n))
	if err != nil {
		// A short body is an error, never io.EOF: the decoders would take it for the end of the object.
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			err = fmt.Errorf("short body (%d of %d bytes): %w", n, length, io.ErrUnexpectedEOF)
		}
		return fail(err)
	}
	return nil
}
