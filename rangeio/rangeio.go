package rangeio

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

const (
	backoffBase   = 100 * time.Millisecond
	backoffMax    = 5 * time.Second
	retryAfterMax = 30 * time.Second
	// backoffShiftMax stops the exponential shift growing past backoffMax, and also keeps it from overflowing.
	backoffShiftMax = 10
	// tailsPerWorker is how many stream tails are remembered for each worker.
	tailsPerWorker = 2
	// runBlocks is how many blocks a stream must read in a row before read-ahead follows it.
	runBlocks   = 2
	halfDivisor = 2
)

var errStalled = errors.New("rangeio: no data received before the stall timeout")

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

// stream is a run of sequential reads: where it will continue, and how many bytes it has read so far.
type stream struct {
	end int64
	run int64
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
	// finished and discard are guarded by ReaderAt.mu: finished is set once the fetch has ended, and
	// discard asks fetch to free the buffer because a reader let go of the block while it was in flight.
	finished bool
	discard  bool
	// prefetch marks a block started by read-ahead: fetch drops its pin and the prefetch slot itself.
	prefetch bool
	// pins counts the reads using the block; a pinned block is never evicted. Guarded by ReaderAt.mu.
	pins int
}

// ReaderAt reads an object through a block cache and is safe for concurrent use.
type ReaderAt struct {
	pool sync.Pool
	rr   RangeReader
	// ctx is kept because io.ReaderAt's ReadAt has no context parameter; Close cancels it.
	ctx       context.Context //nolint:containedctx // see the comment above
	cancel    context.CancelCauseFunc
	blocks    map[int64]*block
	lru       *list.List
	info      Info
	tails     []stream
	cfg       config
	wg        sync.WaitGroup
	fetched   atomic.Int64
	cacheHits atomic.Int64
	retries   atomic.Int64
	requests  atomic.Int64
	tailNext  int
	prefetch  int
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

	if err == nil && r.noteStream(off, end) {
		r.readAhead(last + 1)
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
		Retries:   r.retries.Load(),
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
	if blk := r.pinExistingLocked(idx); blk != nil {
		r.cacheHits.Add(1)
		return blk
	}
	return r.startLocked(idx)
}

// pinExistingLocked pins the cached or in-flight block idx, or returns nil if there is none.
func (r *ReaderAt) pinExistingLocked(idx int64) *block {
	blk, ok := r.blocks[idx]
	if !ok {
		return nil
	}
	if blk.elem != nil {
		r.lru.Remove(blk.elem)
		blk.elem = nil
	}
	blk.pins++
	return blk
}

// startLocked adds block idx to the cache, pinned once, and starts fetching it.
func (r *ReaderAt) startLocked(idx int64) *block {
	length := min(r.blockSize, r.info.Size-idx*r.blockSize)
	buf, _ := r.pool.Get().(*[]byte)
	blk := &block{idx: idx, pins: 1, done: make(chan struct{}), buf: buf, data: (*buf)[:length]}
	r.blocks[idx] = blk
	r.used += length
	r.evictLocked()

	dst := blk.data
	r.wg.Go(func() { r.fetch(blk, dst) })
	return blk
}

// noteStream records that a read covered [off, end) and reports whether it continued a stream that
// has now read at least two blocks' worth in a row. Streams are told apart by where they left off, so
// interleaved workers are each recognised, and the two-block threshold keeps short sequential runs,
// such as one Parquet column chunk among skipped ones, from dragging in blocks nobody reads.
func (r *ReaderAt) noteStream(off, end int64) bool {
	if r.cfg.readAhead == 0 {
		return false
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	for i := range r.tails {
		if r.tails[i].end == off {
			r.tails[i].end = end
			r.tails[i].run += end - off
			return r.tails[i].run >= runBlocks*r.blockSize
		}
	}
	t := stream{end: end, run: end - off}
	if limit := max(tailsPerWorker*r.cfg.workers, 1); len(r.tails) < limit {
		r.tails = append(r.tails, t)
	} else {
		r.tails[r.tailNext] = t
		r.tailNext = (r.tailNext + 1) % limit
	}
	return false
}

// readAhead fetches up to cfg.readAhead blocks starting at block first, in the background, without
// waiting for them. Prefetches have their own cap, so they cannot crowd out blocks readers need.
func (r *ReaderAt) readAhead(first int64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	limit := max(r.cfg.workers, r.cfg.readAhead)
	for idx := first; idx < first+int64(r.cfg.readAhead) && idx*r.blockSize < r.info.Size; idx++ {
		if r.closed || r.prefetch >= limit {
			return
		}
		if _, cached := r.blocks[idx]; cached {
			continue
		}
		r.prefetch++
		r.startLocked(idx).prefetch = true
	}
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
	r.releaseLocked(blk)
}

// releaseLocked is release for a caller that already holds r.mu.
func (r *ReaderAt) releaseLocked(blk *block) {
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

// freeLocked returns the block's buffer to the pool, or marks it to be returned by fetch if the
// fetch is still writing into it: a buffer is never reused while a request may still fill it.
func (r *ReaderAt) freeLocked(blk *block) {
	if !blk.finished {
		blk.discard = true
		return
	}
	if blk.buf != nil {
		r.pool.Put(blk.buf)
		blk.buf, blk.data = nil, nil
	}
}

// fetch reads the block's bytes into dst and wakes everything waiting for it.
func (r *ReaderAt) fetch(blk *block, dst []byte) {
	err := r.fetchInto(blk.idx, dst)

	r.mu.Lock()
	blk.finished = true
	if err != nil {
		blk.err = err
		// A failed block is not cached, so the next read asks for it again.
		if r.blocks[blk.idx] == blk {
			delete(r.blocks, blk.idx)
			r.used -= int64(len(dst))
		}
	}
	if blk.prefetch {
		// Nobody waits on a prefetched block, so its own pin and prefetch slot are dropped here.
		r.prefetch--
		r.releaseLocked(blk)
	}
	if blk.discard {
		r.freeLocked(blk)
	}
	r.mu.Unlock()
	close(blk.done)
}

// fetchInto fills dst with block idx using range requests, retrying transient failures.
func (r *ReaderAt) fetchInto(idx int64, dst []byte) error {
	off, length := idx*r.blockSize, int64(len(dst))

	var err error
	for attempt := 0; ; attempt++ {
		if err = r.attempt(dst, off, length); err == nil {
			return nil
		}
		if r.ctx.Err() != nil {
			// A fetch cut short because the reader was closed or its context ended reports why.
			err = context.Cause(r.ctx)
			break
		}
		if attempt >= r.cfg.maxRetries || !retryable(err) || !r.spendRetry() {
			break
		}
		if sleepErr := r.sleep(backoff(attempt, err)); sleepErr != nil {
			err = sleepErr
			break
		}
	}

	var reqErr *RequestError
	if errors.As(err, &reqErr) {
		return err
	}
	return &RequestError{Op: "read", Name: r.info.Name, Off: off, Len: length, Err: err}
}

// attempt makes one range request and reads the whole body into dst. It gives up when no byte
// arrives for the stall timeout, which suits a large block on a slow link better than a fixed deadline.
func (r *ReaderAt) attempt(dst []byte, off, length int64) error {
	ctx, cancel := context.WithCancel(r.ctx)
	defer cancel()

	var stalled atomic.Bool
	timer := time.AfterFunc(r.cfg.stallTimeout, func() {
		stalled.Store(true)
		cancel()
	})
	defer timer.Stop()

	r.requests.Add(1)
	body, err := r.rr.ReadRange(ctx, off, length)
	if err != nil {
		if stalled.Load() {
			return errStalled
		}
		return err
	}
	defer body.Close()

	n, err := io.ReadFull(&progressReader{r: body, onRead: func() { timer.Reset(r.cfg.stallTimeout) }}, dst)
	r.fetched.Add(int64(n))
	switch {
	case err == nil:
		return nil
	case stalled.Load():
		return errStalled
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		// A short body is an error, never io.EOF: the decoders would take it for the end of the object.
		return fmt.Errorf("short body (%d of %d bytes): %w", n, length, io.ErrUnexpectedEOF)
	default:
		return err
	}
}

// spendRetry takes one retry from the reader's budget, reporting false when it is used up.
func (r *ReaderAt) spendRetry() bool {
	for {
		spent := r.retries.Load()
		if spent >= int64(r.cfg.retryBudget) {
			return false
		}
		if r.retries.CompareAndSwap(spent, spent+1) {
			return true
		}
	}
}

// sleep waits d, or returns early with the reason if the reader is closed or its context ends.
func (r *ReaderAt) sleep(d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()

	select {
	case <-t.C:
		return nil
	case <-r.ctx.Done():
		return context.Cause(r.ctx)
	}
}

// progressReader calls onRead whenever a read returns data.
type progressReader struct {
	r      io.Reader
	onRead func()
}

func (p *progressReader) Read(b []byte) (int, error) {
	n, err := p.r.Read(b)
	if n > 0 {
		p.onRead()
	}
	return n, err //nolint:wrapcheck // a pass-through reader must return the underlying error unchanged
}

// retryable reports whether a failed request is worth repeating: transport errors, short bodies,
// stalls, and the statuses 408, 429 and 5xx, but never a missing, forbidden or replaced object.
func retryable(err error) bool {
	switch {
	case errors.Is(err, ErrNotFound), errors.Is(err, ErrPermission), errors.Is(err, ErrVersionChanged),
		errors.Is(err, ErrRangeUnsupported), errors.Is(err, errBadContentRange):
		return false
	case errors.Is(err, context.Canceled):
		return false
	}
	var reqErr *RequestError
	if errors.As(err, &reqErr) && reqErr.Status != 0 {
		return reqErr.Status == http.StatusRequestTimeout || reqErr.Status == http.StatusTooManyRequests ||
			reqErr.Status >= http.StatusInternalServerError
	}
	return true
}

// backoff returns how long to wait before retry number attempt+1: exponential, jittered, and at
// least as long as the server's Retry-After.
func backoff(attempt int, err error) time.Duration {
	d := min(backoffBase<<min(attempt, backoffShiftMax), backoffMax)
	half := d / halfDivisor
	d = half + rand.N(half+1) //nolint:gosec // jitter, not security
	var reqErr *RequestError
	if errors.As(err, &reqErr) && reqErr.RetryAfter > d {
		d = min(reqErr.RetryAfter, retryAfterMax)
	}
	return d
}
