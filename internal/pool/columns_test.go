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
	failAt  int64
	units   int64
	columns int
}

func (d *unitDecoder) NextUnit(_ context.Context, fn func(formatio.Column) error) (int64, error) {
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

func (d *unitDecoder) Close() error { return nil }

func (d *unitDecoder) Split(limit int) []formatio.ColumnDecoder {
	out := make([]formatio.ColumnDecoder, limit)
	for i := range out {
		out[i] = d
	}
	return out
}

type countingSink struct {
	columns, rows *atomic.Int64
}

func (s countingSink) ConsumeColumn(formatio.Column) error { s.columns.Add(1); return nil }
func (s countingSink) CountRows(n int64)                   { s.rows.Add(n) }

func TestRunColumns_ReadsEveryUnitOnceAcrossWorkers(t *testing.T) {
	t.Parallel()

	var columns, rows, sinks atomic.Int64
	dec := &unitDecoder{next: new(atomic.Int64), failAt: -1, units: 50, columns: 3}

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
	dec := &unitDecoder{next: new(atomic.Int64), failAt: 7, units: 50, columns: 1}

	err := pool.RunColumns(context.Background(), 3, dec, func() (formatio.ColumnSink, error) {
		return countingSink{&columns, &rows}, nil
	})

	require.ErrorIs(t, err, errUnitFailed)
}

func TestRunColumns_ReportsASinkConstructionErrorBeforeReading(t *testing.T) {
	t.Parallel()

	dec := &unitDecoder{next: new(atomic.Int64), failAt: -1, units: 5, columns: 1}
	err := pool.RunColumns(context.Background(), 2, dec, func() (formatio.ColumnSink, error) {
		return nil, errUnitFailed
	})

	require.ErrorIs(t, err, errUnitFailed)
	assert.Zero(t, dec.next.Load(), "no unit should have been claimed")
}
