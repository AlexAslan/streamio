package pool_test

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/internal/formatio"
	"github.com/AlexAslan/streamio/internal/pool"
)

var errUnitFailed = errors.New("unit failed")

// unitDecoder hands out units numbered 0..units-1 through a shared counter, one row each.
type unitDecoder struct {
	next    *atomic.Int64
	calls   *atomic.Int64
	closed  *atomic.Int64
	failAt  int64
	units   int64
	columns int
}

func (d *unitDecoder) NextUnit(ctx context.Context, fn func(formatio.Column) error) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	d.calls.Add(1)
	unit := d.next.Add(1) - 1
	if unit >= d.units {
		return 0, io.EOF
	}
	if unit == d.failAt {
		return 0, errUnitFailed
	}
	for range d.columns {
		if err := fn(formatio.Column{Name: "c", Rows: 1}); err != nil {
			return 0, err
		}
	}
	return 1, nil
}

func (d *unitDecoder) Close() error { d.closed.Add(1); return nil }

func (d *unitDecoder) Split(limit int) []formatio.ColumnDecoder {
	// Each worker gets a decoder of its own, sharing only the unit counter, like the real ones.
	out := make([]formatio.ColumnDecoder, limit)
	out[0] = d
	for i := 1; i < limit; i++ {
		clone := *d
		out[i] = &clone
	}
	return out
}

func newUnitDecoder(units, failAt int64, columns int) *unitDecoder {
	return &unitDecoder{
		next: new(atomic.Int64), calls: new(atomic.Int64), closed: new(atomic.Int64),
		units: units, failAt: failAt, columns: columns,
	}
}

type countingSink struct {
	columns, rows *atomic.Int64
}

func (s countingSink) ConsumeColumn(formatio.Column) error { s.columns.Add(1); return nil }
func (s countingSink) CountRows(n int64)                   { s.rows.Add(n) }

func TestRunColumns_ReadsEveryUnitOnceAcrossWorkers(t *testing.T) {
	t.Parallel()

	var columns, rows, sinks atomic.Int64
	dec := newUnitDecoder(50, -1, 3)

	err := pool.RunColumns(context.Background(), 4, dec, func() (formatio.ColumnSink, error) {
		sinks.Add(1)
		return countingSink{&columns, &rows}, nil
	})

	require.NoError(t, err)
	assert.Equal(t, int64(4), sinks.Load(), "one sink per worker")
	assert.Equal(t, int64(50), rows.Load())
	assert.Equal(t, int64(150), columns.Load())
}

func TestRunColumns_ReportsADecoderError(t *testing.T) {
	t.Parallel()

	var columns, rows atomic.Int64
	dec := newUnitDecoder(50, 7, 1)

	err := pool.RunColumns(context.Background(), 3, dec, func() (formatio.ColumnSink, error) {
		return countingSink{&columns, &rows}, nil
	})

	require.ErrorIs(t, err, errUnitFailed)
	assert.Less(t, rows.Load(), int64(50), "a failed run must stop before reading everything")
}

func TestRunColumns_StopsWhenTheContextIsCancelled(t *testing.T) {
	t.Parallel()

	var columns, rows atomic.Int64
	dec := newUnitDecoder(1<<30, -1, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := pool.RunColumns(ctx, 3, dec, func() (formatio.ColumnSink, error) {
		return countingSink{&columns, &rows}, nil
	})

	require.ErrorIs(t, err, context.Canceled)
	assert.Zero(t, rows.Load())
}

func TestRunColumns_AnEmptyInputCountsNothing(t *testing.T) {
	t.Parallel()

	var columns, rows atomic.Int64
	dec := newUnitDecoder(0, -1, 2)

	err := pool.RunColumns(context.Background(), 4, dec, func() (formatio.ColumnSink, error) {
		return countingSink{&columns, &rows}, nil
	})

	require.NoError(t, err)
	assert.Zero(t, rows.Load())
	assert.Zero(t, columns.Load())
}

func TestRunColumns_ClosesTheDecodersItSplit(t *testing.T) {
	t.Parallel()

	var columns, rows atomic.Int64
	dec := newUnitDecoder(10, -1, 1)

	require.NoError(t, pool.RunColumns(context.Background(), 4, dec, func() (formatio.ColumnSink, error) {
		return countingSink{&columns, &rows}, nil
	}))

	assert.Equal(t, int64(3), dec.closed.Load(), "every decoder but the caller's own is closed")
}

func TestRunColumns_ReportsASinkConstructionErrorBeforeReading(t *testing.T) {
	t.Parallel()

	dec := newUnitDecoder(5, -1, 1)
	err := pool.RunColumns(context.Background(), 2, dec, func() (formatio.ColumnSink, error) {
		return nil, errUnitFailed
	})

	require.ErrorIs(t, err, errUnitFailed)
	assert.Zero(t, dec.next.Load(), "no unit should have been claimed")
}
