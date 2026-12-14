package rangeio_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/rangeio"
)

var errFake = errors.New("fake store failure")

// fakeObject is an in-memory RangeReader that can be told to wait, fail or cut a body short.
type fakeObject struct {
	failErr     error
	gate        chan struct{}
	data        []byte
	ranges      [][2]int64
	failures    atomic.Int64
	truncations atomic.Int64
	requests    atomic.Int64
	hangs       atomic.Int64
	hangBodies  atomic.Int64
	violations  atomic.Int64
	mu          sync.Mutex
}

func newFake(data []byte) *fakeObject { return &fakeObject{data: data} }

func (f *fakeObject) ReadRange(ctx context.Context, off, length int64) (io.ReadCloser, error) {
	f.requests.Add(1)
	f.mu.Lock()
	f.ranges = append(f.ranges, [2]int64{off, length})
	f.mu.Unlock()

	if off < 0 || length <= 0 || off+length > int64(len(f.data)) {
		f.violations.Add(1)
		return nil, errFake
	}
	if f.gate != nil {
		select {
		case <-f.gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if f.hangs.Add(-1) >= 0 {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if f.failures.Add(-1) >= 0 {
		if f.failErr != nil {
			return nil, f.failErr
		}
		return nil, errFake
	}
	body := f.data[off : off+length]
	if f.hangBodies.Add(-1) >= 0 {
		return &hangingBody{ctx: ctx, head: body[:len(body)/2]}, nil
	}
	if f.truncations.Add(-1) >= 0 {
		body = body[:len(body)/2]
	}
	return io.NopCloser(bytes.NewReader(body)), nil
}

func (f *fakeObject) recorded() [][2]int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][2]int64(nil), f.ranges...)
}

// testData returns n bytes that differ from block to block, so a misplaced block shows up.
func testData(n int) []byte {
	data := make([]byte, n)
	for i := range data {
		data[i] = byte(i*31 + i/251 + 7)
	}
	return data
}

// openFake returns a ReaderAt over data that is closed when the test ends.
func openFake(t *testing.T, f *fakeObject, opts ...rangeio.Option) *rangeio.ReaderAt {
	t.Helper()

	info := rangeio.Info{Name: "fake://bucket/object", Version: "v1", Size: int64(len(f.data))}
	r, err := rangeio.New(context.Background(), info, f, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, r.Close()) })
	return r
}

// hangingBody delivers head, then blocks until its context ends.
type hangingBody struct {
	ctx  context.Context //nolint:containedctx // a test double that must block on its request's context
	head []byte
}

func (b *hangingBody) Read(p []byte) (int, error) {
	if len(b.head) > 0 {
		n := copy(p, b.head)
		b.head = b.head[n:]
		return n, nil
	}
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}

func (b *hangingBody) Close() error { return nil }
