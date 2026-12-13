package streamio_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio"
)

// writeArrowMapsFile writes rows with maps of every size, including none and null, across several
// record batches, so batches start and end in the middle of a record batch's entries.
func writeArrowMapsFile(t *testing.T, n, perBatch int, itemType arrow.DataType) string {
	t.Helper()

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "attrs", Type: arrow.MapOf(arrow.BinaryTypes.String, itemType), Nullable: true},
		{Name: "msg", Type: arrow.BinaryTypes.String},
	}, nil)
	path := filepath.Join(t.TempDir(), "maps.arrow")
	f, err := os.Create(path)
	require.NoError(t, err)
	w, err := ipc.NewFileWriter(f, ipc.WithSchema(schema))
	require.NoError(t, err)

	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	flush := func() {
		rec := b.NewRecordBatch()
		defer rec.Release()
		require.NoError(t, w.Write(rec))
	}
	for i := range n {
		b.Field(0).(*array.Int64Builder).Append(int64(i))
		mb := b.Field(1).(*array.MapBuilder)
		switch i % 5 {
		case 0:
			mb.AppendNull()
		default:
			mb.Append(true)
			for k := range i % 7 {
				mb.KeyBuilder().(*array.StringBuilder).Append(fmt.Sprintf("k%d", k))
				switch ib := mb.ItemBuilder().(type) {
				case *array.StringBuilder:
					if (i+k)%4 == 0 {
						ib.AppendNull()
					} else {
						ib.Append(fmt.Sprintf("v%d", (i+k)%11))
					}
				case *array.Int64Builder:
					ib.Append(int64(i + k))
				}
			}
		}
		b.Field(2).(*array.StringBuilder).Append(fmt.Sprintf("m%d", i))
		if (i+1)%perBatch == 0 {
			flush()
		}
	}
	if n%perBatch != 0 {
		flush()
	}
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())
	return path
}

func TestConsumeColumns_ArrowMaps(t *testing.T) {
	const rows = 1300
	path := writeArrowMapsFile(t, rows, 400, arrow.BinaryTypes.String)
	for _, workers := range []int{1, 3} {
		for _, batch := range []int{1, 7, 100, 100_000} {
			var mu sync.Mutex
			var want, got []string
			opts := []streamio.Option{streamio.WithParallelWorkers(workers), streamio.WithBatchSize(batch)}
			_, err := streamio.ConsumeFile(context.Background(), path, func() (streamio.RecordConsumer, error) {
				return recordsCollector{&mu, &want}, nil
			}, opts...)
			require.NoError(t, err)
			err = streamio.ConsumeColumns(context.Background(), path, func() (streamio.ColumnConsumer, error) {
				return batchCollector{&mu, &got}, nil
			}, opts...)
			require.NoError(t, err, "workers %d batch %d", workers, batch)

			slices.Sort(want)
			slices.Sort(got)
			require.Len(t, got, rows)
			assert.Equal(t, want, got, "workers %d batch %d", workers, batch)
		}
	}
}

// TestConsumeColumns_ArrowMapOfIntegers checks a map that is not of strings is read as records only.
func TestConsumeColumns_ArrowMapOfIntegers(t *testing.T) {
	path := writeArrowMapsFile(t, 10, 10, arrow.PrimitiveTypes.Int64)
	err := streamio.ConsumeColumns(context.Background(), path, func() (streamio.ColumnConsumer, error) {
		return batchCollector{&sync.Mutex{}, &[]string{}}, nil
	})
	require.ErrorIs(t, err, streamio.ErrNotColumnar)

	var mu sync.Mutex
	var rows []string
	_, err = streamio.ConsumeFile(context.Background(), path, func() (streamio.RecordConsumer, error) {
		return recordsCollector{&mu, &rows}, nil
	})
	require.NoError(t, err)
	assert.Len(t, rows, 10)
}
