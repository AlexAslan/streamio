package rangeio_test

import (
	"context"
	"io"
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
