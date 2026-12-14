package rangeio_test

import (
	"io"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/rangeio"
)

func TestReaderAt_RetriesTransientFailures(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newFake(testData(300))
		f.failures.Store(2)
		r := openFake(t, f, rangeio.WithBlockSize(100))

		buf := make([]byte, 50)
		n, err := r.ReadAt(buf, 0)
		require.NoError(t, err)
		assert.Equal(t, 50, n)
		assert.Equal(t, f.data[:50], buf)
		assert.Equal(t, int64(3), f.requests.Load())
		assert.Equal(t, int64(2), r.Stats().Retries)
	})
}

func TestReaderAt_RetriesTruncatedBody(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newFake(testData(300))
		f.truncations.Store(1)
		r := openFake(t, f, rangeio.WithBlockSize(100))

		buf := make([]byte, 100)
		_, err := r.ReadAt(buf, 0)
		require.NoError(t, err)
		assert.Equal(t, f.data[:100], buf)
		assert.Equal(t, int64(1), r.Stats().Retries)
	})
}

func TestReaderAt_GivesUpAfterMaxRetries(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newFake(testData(300))
		f.failures.Store(100)
		r := openFake(t, f, rangeio.WithBlockSize(100), rangeio.WithMaxRetries(2))

		_, err := r.ReadAt(make([]byte, 50), 0)
		require.ErrorIs(t, err, errFake)
		assert.Equal(t, int64(3), f.requests.Load(), "one try and two retries")
	})
}

func TestReaderAt_DoesNotRetryPermanentErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err  error
		name string
	}{
		{name: "not found", err: rangeio.ErrNotFound},
		{name: "permission", err: rangeio.ErrPermission},
		{name: "version changed", err: rangeio.ErrVersionChanged},
		{name: "range unsupported", err: rangeio.ErrRangeUnsupported},
		{name: "client error status", err: &rangeio.RequestError{Status: 400, Err: errFake}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := newFake(testData(100))
			f.failures.Store(100)
			f.failErr = tt.err
			r := openFake(t, f)

			_, err := r.ReadAt(make([]byte, 10), 0)
			require.ErrorIs(t, err, tt.err)
			assert.Equal(t, int64(1), f.requests.Load())
		})
	}
}

func TestReaderAt_RetriesRetryableStatuses(t *testing.T) {
	t.Parallel()

	for _, status := range []int{408, 429, 500, 503} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				f := newFake(testData(100))
				f.failures.Store(1)
				f.failErr = &rangeio.RequestError{Status: status, Err: errFake}
				r := openFake(t, f)

				_, err := r.ReadAt(make([]byte, 10), 0)
				require.NoError(t, err)
				assert.Equal(t, int64(2), f.requests.Load())
			})
		})
	}
}

func TestReaderAt_RetryBudgetIsShared(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newFake(testData(300))
		f.failures.Store(100)
		r := openFake(t, f, rangeio.WithBlockSize(100), rangeio.WithReadAhead(0), rangeio.WithRetryBudget(1))

		_, err := r.ReadAt(make([]byte, 10), 0)
		require.Error(t, err)
		_, err = r.ReadAt(make([]byte, 10), 100)
		require.Error(t, err)

		assert.Equal(t, int64(1), r.Stats().Retries, "the second block gets no retry once the budget is spent")
		assert.Equal(t, int64(3), f.requests.Load())
	})
}

func TestReaderAt_HonoursRetryAfter(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newFake(testData(100))
		f.failures.Store(1)
		f.failErr = &rangeio.RequestError{Status: 429, RetryAfter: 10 * time.Second, Err: errFake}
		r := openFake(t, f)

		start := time.Now()
		_, err := r.ReadAt(make([]byte, 10), 0)
		require.NoError(t, err)
		assert.GreaterOrEqual(t, time.Since(start), 10*time.Second)
	})
}

func TestReaderAt_BackoffGrowsAndIsBounded(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newFake(testData(100))
		f.failures.Store(3)
		r := openFake(t, f, rangeio.WithMaxRetries(5))

		start := time.Now()
		_, err := r.ReadAt(make([]byte, 10), 0)
		require.NoError(t, err)
		waited := time.Since(start)
		// Delays are jittered between half and all of 100ms, 200ms and 400ms.
		assert.GreaterOrEqual(t, waited, 350*time.Millisecond)
		assert.LessOrEqual(t, waited, 700*time.Millisecond)
	})
}

func TestReaderAt_StallTimeout(t *testing.T) {
	t.Parallel()

	t.Run("a request that never answers is retried", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			f := newFake(testData(100))
			f.hangs.Store(1)
			r := openFake(t, f, rangeio.WithStallTimeout(5*time.Second))

			start := time.Now()
			_, err := r.ReadAt(make([]byte, 10), 0)
			require.NoError(t, err)
			assert.GreaterOrEqual(t, time.Since(start), 5*time.Second)
			assert.Equal(t, int64(1), r.Stats().Retries)
		})
	})

	t.Run("a body that stops mid-way is retried", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			f := newFake(testData(100))
			f.hangBodies.Store(1)
			r := openFake(t, f, rangeio.WithStallTimeout(5*time.Second))

			buf := make([]byte, 100)
			_, err := r.ReadAt(buf, 0)
			require.NoError(t, err)
			assert.Equal(t, f.data, buf)
			assert.Equal(t, int64(1), r.Stats().Retries)
		})
	})

	t.Run("a stall that keeps happening is an error", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			f := newFake(testData(100))
			f.hangs.Store(100)
			r := openFake(t, f, rangeio.WithStallTimeout(time.Second), rangeio.WithMaxRetries(1))

			_, err := r.ReadAt(make([]byte, 10), 0)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "stall timeout")
			require.NotErrorIs(t, err, io.EOF)
		})
	})
}

func TestReaderAt_CloseDuringBackoff(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newFake(testData(100))
		f.failures.Store(100)
		r := openFake(t, f)

		var done atomic.Bool
		go func() {
			_, _ = r.ReadAt(make([]byte, 10), 0)
			done.Store(true)
		}()
		synctest.Wait()
		require.NoError(t, r.Close())
		synctest.Wait()
		assert.True(t, done.Load(), "a read waiting out a backoff returns when the reader closes")
	})
}
