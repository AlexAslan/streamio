package rangeio_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"runtime"
	"runtime/pprof"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/rangeio"
)

type nopRangeReader struct{}

func (nopRangeReader) ReadRange(context.Context, int64, int64) (io.ReadCloser, error) {
	return nil, rangeio.ErrNotFound
}

func TestNew(t *testing.T) {
	t.Parallel()

	info := rangeio.Info{Name: "s3://b/k", Size: 10}

	t.Run("defaults", func(t *testing.T) {
		t.Parallel()

		r, err := rangeio.New(context.Background(), info, nopRangeReader{})
		require.NoError(t, err)
		assert.Equal(t, int64(10), r.Size())
		require.NoError(t, r.Close())
	})

	t.Run("every option", func(t *testing.T) {
		t.Parallel()

		r, err := rangeio.New(context.Background(), info, nopRangeReader{},
			rangeio.WithBlockSize(1<<20), rangeio.WithCacheBlocks(4), rangeio.WithWorkers(2),
			rangeio.WithMemoryLimit(1<<30), rangeio.WithReadAhead(0), rangeio.WithStallTimeout(time.Second),
			rangeio.WithMaxRetries(0),
		)
		require.NoError(t, err)
		require.NoError(t, r.Close())
	})

	t.Run("nil reader", func(t *testing.T) {
		t.Parallel()

		_, err := rangeio.New(context.Background(), info, nil)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "nil RangeReader")
	})

	t.Run("negative size", func(t *testing.T) {
		t.Parallel()

		_, err := rangeio.New(context.Background(), rangeio.Info{Name: "s3://b/k", Size: -1}, nopRangeReader{})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "must not be negative")
	})
}

func TestNew_RejectsInvalidOptions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		opt  rangeio.Option
		want string
	}{
		{"zero block size", rangeio.WithBlockSize(0), "block size must be positive"},
		{"zero cache blocks", rangeio.WithCacheBlocks(0), "cache blocks must be positive"},
		{"zero workers", rangeio.WithWorkers(0), "workers must be positive"},
		{"zero memory limit", rangeio.WithMemoryLimit(0), "memory limit must be positive"},
		{"negative read-ahead", rangeio.WithReadAhead(-1), "read-ahead must not be negative"},
		{"zero stall timeout", rangeio.WithStallTimeout(0), "stall timeout must be positive"},
		{"negative retries", rangeio.WithMaxRetries(-1), "max retries must not be negative"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := rangeio.New(context.Background(), rangeio.Info{}, nopRangeReader{}, tt.opt)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.want)
		})
	}
}

func TestReaderAt_ReadAt(t *testing.T) {
	t.Parallel()

	const size, blockSize = 1000, 128

	tests := []struct {
		name   string
		off    int64
		length int
	}{
		{"whole object", 0, size},
		{"inside one block", 10, 20},
		{"exactly one block", 128, 128},
		{"spans two blocks", 100, 60},
		{"spans many blocks unaligned", 37, 700},
		{"ends on a block boundary", 100, 28},
		{"last partial block", 900, 100},
		{"one byte", 500, 1},
		{"last byte", size - 1, 1},
		{"runs past the end", 950, 200},
		{"starts at the end", size, 10},
		{"starts past the end", size + 50, 10},
		{"empty buffer inside", 10, 0},
		{"empty buffer at the end", size, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			data := testData(size)
			r := openFake(t, newFake(data), rangeio.WithBlockSize(blockSize))

			got := make([]byte, tt.length)
			n, err := r.ReadAt(got, tt.off)

			want := make([]byte, tt.length)
			wantN, wantErr := bytes.NewReader(data).ReadAt(want, tt.off)

			assert.Equal(t, wantN, n)
			assert.Equal(t, want[:wantN], got[:n])
			assert.Equal(t, wantErr == nil, err == nil)
			assert.Equal(t, errors.Is(wantErr, io.EOF), errors.Is(err, io.EOF))
		})
	}
}

func TestReaderAt_ReadAt_NegativeOffset(t *testing.T) {
	t.Parallel()

	r := openFake(t, newFake(testData(10)))

	n, err := r.ReadAt(make([]byte, 4), -1)
	require.Error(t, err)
	require.NotErrorIs(t, err, io.EOF)
	assert.Zero(t, n)
}

func TestReaderAt_ReadAt_EmptyObject(t *testing.T) {
	t.Parallel()

	r := openFake(t, newFake(nil))

	n, err := r.ReadAt(make([]byte, 4), 0)
	require.ErrorIs(t, err, io.EOF)
	assert.Zero(t, n)
}

func TestReaderAt_SmallObjectIsOneRequest(t *testing.T) {
	t.Parallel()

	f := newFake(testData(300))
	r := openFake(t, f) // the default block is far larger than the object

	got := make([]byte, 300)
	for _, off := range []int64{0, 100, 250} {
		_, _ = r.ReadAt(got[:50], off)
	}
	n, err := r.ReadAt(got, 0)
	require.NoError(t, err)
	assert.Equal(t, 300, n)
	assert.Equal(t, f.data, got)
	assert.Equal(t, int64(1), f.requests.Load())
	assert.Equal(t, [][2]int64{{0, 300}}, f.recorded())
}

func TestReaderAt_FetchesEachBlockOnceForConcurrentReaders(t *testing.T) {
	t.Parallel()

	const readers = 8

	f := newFake(testData(1000))
	f.gate = make(chan struct{})
	r := openFake(t, f, rangeio.WithBlockSize(500), rangeio.WithCacheBlocks(8))

	var wg sync.WaitGroup
	results := make([][]byte, readers)
	for i := range readers {
		wg.Go(func() {
			buf := make([]byte, 100)
			if _, err := r.ReadAt(buf, 10); err == nil {
				results[i] = buf
			}
		})
	}
	require.Eventually(t, func() bool { return f.requests.Load() == 1 }, 5*time.Second, time.Millisecond)
	close(f.gate)
	wg.Wait()

	for i := range results {
		assert.Equal(t, f.data[10:110], results[i], "reader %d", i)
	}
	assert.Equal(t, int64(1), f.requests.Load())
	assert.Equal(t, int64(readers-1), r.Stats().CacheHits)
}

func TestReaderAt_EvictsLeastRecentlyUsed(t *testing.T) {
	t.Parallel()

	f := newFake(testData(500))
	r := openFake(t, f, rangeio.WithBlockSize(100), rangeio.WithCacheBlocks(2), rangeio.WithReadAhead(0))

	readBlock := func(k int64) {
		t.Helper()
		buf := make([]byte, 100)
		_, err := r.ReadAt(buf, k*100)
		require.NoError(t, err)
		require.Equal(t, f.data[k*100:(k+1)*100], buf)
	}

	readBlock(0) // fetch
	readBlock(1) // fetch
	readBlock(0) // hit, now the most recently used
	readBlock(2) // fetch, evicts block 1
	readBlock(0) // still cached
	assert.Equal(t, int64(3), f.requests.Load())
	readBlock(1) // evicted earlier, fetched again
	assert.Equal(t, int64(4), f.requests.Load())
}

func TestReaderAt_MemoryLimitEvicts(t *testing.T) {
	t.Parallel()

	f := newFake(testData(300))
	r := openFake(t, f, rangeio.WithBlockSize(100), rangeio.WithCacheBlocks(8), rangeio.WithReadAhead(0),
		rangeio.WithMemoryLimit(100))

	buf := make([]byte, 100)
	for _, off := range []int64{0, 100, 0} {
		_, err := r.ReadAt(buf, off)
		require.NoError(t, err)
	}
	assert.Equal(t, int64(3), f.requests.Load(), "a one-block memory limit cannot keep block 0")
}

func TestReaderAt_PinnedBlocksAreNotEvicted(t *testing.T) {
	t.Parallel()

	f := newFake(testData(500))
	r := openFake(t, f, rangeio.WithBlockSize(100), rangeio.WithCacheBlocks(1))

	got := make([]byte, 500)
	n, err := r.ReadAt(got, 0) // claims three blocks at once against a cache of one
	require.NoError(t, err)
	assert.Equal(t, 500, n)
	assert.Equal(t, f.data, got)
	assert.Equal(t, int64(5), f.requests.Load())
}

func TestReaderAt_ConcurrentRandomReads(t *testing.T) {
	t.Parallel()

	const size, workers, reads = 20_000, 8, 200

	f := newFake(testData(size))
	r := openFake(t, f, rangeio.WithBlockSize(512), rangeio.WithCacheBlocks(4))

	var wg sync.WaitGroup
	var bad atomic.Int64
	for w := range workers {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(w), 1))
			for range reads {
				off := rng.Int64N(size + 100)
				buf := make([]byte, rng.IntN(3000))
				n, err := r.ReadAt(buf, off)

				want := make([]byte, len(buf))
				wantN, wantErr := bytes.NewReader(f.data).ReadAt(want, off)
				if n != wantN || !bytes.Equal(buf[:n], want[:wantN]) || errors.Is(err, io.EOF) != errors.Is(wantErr, io.EOF) {
					bad.Add(1)
				}
			}
		})
	}
	wg.Wait()

	assert.Zero(t, bad.Load())
	assert.Zero(t, f.violations.Load())
}

func TestReaderAt_RequestsStayInsideTheObject(t *testing.T) {
	t.Parallel()

	f := newFake(testData(1050))
	r := openFake(t, f, rangeio.WithBlockSize(100))

	buf := make([]byte, 2000)
	_, _ = r.ReadAt(buf, 0)

	require.NotEmpty(t, f.recorded())
	for _, rg := range f.recorded() {
		assert.Zero(t, rg[0]%100, "request %v is not block aligned", rg)
		assert.LessOrEqual(t, rg[0]+rg[1], int64(1050), "request %v ends past the object", rg)
	}
	assert.Zero(t, f.violations.Load())
}

func TestReaderAt_FetchErrorIsNotCached(t *testing.T) {
	t.Parallel()

	f := newFake(testData(300))
	f.failures.Store(1)
	r := openFake(t, f, rangeio.WithBlockSize(100), rangeio.WithMaxRetries(0))

	buf := make([]byte, 50)
	_, err := r.ReadAt(buf, 0)
	require.ErrorIs(t, err, errFake)
	require.NotErrorIs(t, err, io.EOF)

	var reqErr *rangeio.RequestError
	require.ErrorAs(t, err, &reqErr)
	assert.Equal(t, "fake://bucket/object", reqErr.Name)

	n, err := r.ReadAt(buf, 0)
	require.NoError(t, err)
	assert.Equal(t, 50, n)
	assert.Equal(t, f.data[:50], buf)
	assert.Equal(t, int64(2), f.requests.Load())
}

func TestReaderAt_TruncatedBodyIsAnErrorNotEOF(t *testing.T) {
	t.Parallel()

	f := newFake(testData(300))
	f.truncations.Store(1)
	r := openFake(t, f, rangeio.WithBlockSize(100), rangeio.WithMaxRetries(0))

	buf := make([]byte, 50)
	n, err := r.ReadAt(buf, 0)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.NotErrorIs(t, err, io.EOF, "a short body must never look like the end of the object")
	assert.Contains(t, err.Error(), "short body")
	assert.Zero(t, n)

	_, err = r.ReadAt(buf, 0)
	require.NoError(t, err)
}

func TestReaderAt_Stats(t *testing.T) {
	t.Parallel()

	f := newFake(testData(250))
	r := openFake(t, f, rangeio.WithBlockSize(100), rangeio.WithReadAhead(0))

	buf := make([]byte, 250)
	_, err := r.ReadAt(buf, 0)
	require.NoError(t, err)
	_, err = r.ReadAt(buf[:10], 0)
	require.NoError(t, err)

	assert.Equal(t, rangeio.Stats{Requests: 3, Bytes: 250, CacheHits: 1}, r.Stats())
}

func TestReaderAt_ReadAfterClose(t *testing.T) {
	t.Parallel()

	r := openFake(t, newFake(testData(100)))
	require.NoError(t, r.Close())
	require.NoError(t, r.Close(), "Close is safe to call twice")

	n, err := r.ReadAt(make([]byte, 10), 0)
	require.ErrorIs(t, err, rangeio.ErrClosed)
	assert.Zero(t, n)
}

// TestReaderAt_CloseStopsFetches counts goroutines, so it must not run alongside parallel tests.
//
//nolint:paralleltest // a goroutine count is only meaningful while no parallel test is running
func TestReaderAt_CloseStopsFetches(t *testing.T) {
	// Not parallel: the leak profile is process-wide, so a goroutine another test has left blocked would count.
	before := leakedGoroutines(t)

	f := newFake(testData(1000))
	f.gate = make(chan struct{}) // never opened: every fetch hangs until the reader is closed
	r, err := rangeio.New(context.Background(), rangeio.Info{Name: "fake://o", Size: 1000}, f,
		rangeio.WithBlockSize(100))
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() {
		_, readErr := r.ReadAt(make([]byte, 1000), 0)
		done <- readErr
	}()
	require.Eventually(t, func() bool { return f.requests.Load() >= 1 }, 5*time.Second, time.Millisecond)

	require.NoError(t, r.Close())
	require.ErrorIs(t, <-done, rangeio.ErrClosed)

	assert.Equal(t, before, leakedGoroutines(t), "goroutines left blocked forever")
}

// leakedGoroutines runs the runtime's leak detector and returns how many goroutines it has found
// blocked on something nothing can reach. Writing the profile is what triggers the detection.
func leakedGoroutines(t *testing.T) int {
	t.Helper()

	runtime.GC()
	profile := pprof.Lookup("goroutineleak")
	require.NotNil(t, profile)
	require.NoError(t, profile.WriteTo(io.Discard, 1))
	return profile.Count()
}

func TestReaderAt_CallerContextCancelStopsReads(t *testing.T) {
	t.Parallel()

	f := newFake(testData(300))
	f.gate = make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	r, err := rangeio.New(ctx, rangeio.Info{Name: "fake://o", Size: 300}, f, rangeio.WithBlockSize(100))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, r.Close()) })

	done := make(chan error, 1)
	go func() {
		_, readErr := r.ReadAt(make([]byte, 100), 0)
		done <- readErr
	}()
	require.Eventually(t, func() bool { return f.requests.Load() == 1 }, 5*time.Second, time.Millisecond)

	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}

func FuzzReaderAt(f *testing.F) {
	f.Add(uint16(1000), uint16(128), int64(0), uint16(1000), uint8(2))
	f.Add(uint16(1000), uint16(128), int64(900), uint16(300), uint8(0))
	f.Add(uint16(1), uint16(1), int64(0), uint16(1), uint8(3))
	f.Add(uint16(0), uint16(64), int64(0), uint16(10), uint8(1))
	f.Add(uint16(500), uint16(100), int64(-1), uint16(10), uint8(1))
	f.Add(uint16(500), uint16(7), int64(499), uint16(5), uint8(2))

	f.Fuzz(func(t *testing.T, size, blockSize uint16, off int64, length uint16, readAhead uint8) {
		data := testData(int(size % 4096))
		fake := newFake(data)
		r := openFake(t, fake, rangeio.WithBlockSize(int(blockSize%512)+1), rangeio.WithCacheBlocks(3),
			rangeio.WithReadAhead(int(readAhead%4)))
		off %= int64(len(data) + 64)

		got := make([]byte, length%2048)
		n, err := r.ReadAt(got, off)

		want := make([]byte, len(got))
		wantN, wantErr := bytes.NewReader(data).ReadAt(want, off)

		if n != wantN || !bytes.Equal(got[:n], want[:wantN]) {
			t.Fatalf("ReadAt(len %d, off %d) = %d bytes, want %d", len(got), off, n, wantN)
		}
		if (err == nil) != (wantErr == nil) || errors.Is(err, io.EOF) != errors.Is(wantErr, io.EOF) {
			t.Fatalf("ReadAt(len %d, off %d) error = %v, want %v", len(got), off, err, wantErr)
		}
		if fake.violations.Load() != 0 {
			t.Fatalf("a request went outside the object")
		}
	})
}
