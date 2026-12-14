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
	// gate, when set, holds every request until it is closed or the request's context ends.
	gate chan struct{}
	data []byte
	// ranges records every (offset, length) asked for.
	ranges [][2]int64
	mu     sync.Mutex

	// failures and truncations are how many of the next requests fail or return half a body.
	failures    atomic.Int64
	truncations atomic.Int64
	requests    atomic.Int64
	// violations counts requests outside the object, which a correct reader never makes.
	violations atomic.Int64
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
	if f.failures.Add(-1) >= 0 {
		return nil, errFake
	}
	body := f.data[off : off+length]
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
