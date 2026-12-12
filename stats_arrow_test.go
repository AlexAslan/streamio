package streamio_test

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio"
)

// writeWideArrow writes rows covering every scalar Arrow type the columnar path reads, with nulls,
// empty strings, signed zeros and NaNs, spread over several record batches.
func writeWideArrow(t *testing.T, rows, perBatch int) string {
	t.Helper()

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "i8", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
		{Name: "i16", Type: arrow.PrimitiveTypes.Int16, Nullable: true},
		{Name: "i32", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "i64", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "u8", Type: arrow.PrimitiveTypes.Uint8, Nullable: true},
		{Name: "u64", Type: arrow.PrimitiveTypes.Uint64, Nullable: true},
		{Name: "f32", Type: arrow.PrimitiveTypes.Float32, Nullable: true},
		{Name: "f64", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
		{Name: "flag", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		{Name: "word", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "blob", Type: arrow.BinaryTypes.Binary, Nullable: true},
		{Name: "d32", Type: arrow.FixedWidthTypes.Date32, Nullable: true},
		{Name: "d64", Type: arrow.FixedWidthTypes.Date64, Nullable: true},
		{Name: "ts", Type: &arrow.TimestampType{Unit: arrow.Microsecond}, Nullable: true},
	}, nil)

	path := filepath.Join(t.TempDir(), "wide.arrow")
	f, err := os.Create(path)
	require.NoError(t, err)
	w, err := ipc.NewFileWriter(f, ipc.WithSchema(schema))
	require.NoError(t, err)

	words := []string{"alpha", "beta", "", "gamma"}
	floats := []float64{0, math.Copysign(0, -1), 1.5, -2.25, math.NaN(), math.Inf(-1), 0.1}
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()

	for start := 0; start < rows; start += perBatch {
		for i := start; i < min(start+perBatch, rows); i++ {
			null := func(n int) bool { return i%n == 0 }
			set := func(col int, v func()) {
				if null(col + 3) {
					b.Field(col).AppendNull()
					return
				}
				v()
			}
			set(0, func() { b.Field(0).(*array.Int8Builder).Append(int8(i%9 - 4)) })
			set(1, func() { b.Field(1).(*array.Int16Builder).Append(int16(i%11 - 5)) })
			set(2, func() { b.Field(2).(*array.Int32Builder).Append(int32(i%13 - 6)) })
			set(3, func() { b.Field(3).(*array.Int64Builder).Append(int64(i%211) - 100) })
			set(4, func() { b.Field(4).(*array.Uint8Builder).Append(uint8(i % 7)) })
			set(5, func() { b.Field(5).(*array.Uint64Builder).Append(uint64(i%5) << 62) })
			set(6, func() { b.Field(6).(*array.Float32Builder).Append(float32(floats[i%len(floats)])) })
			set(7, func() { b.Field(7).(*array.Float64Builder).Append(floats[i%len(floats)]) })
			set(8, func() { b.Field(8).(*array.BooleanBuilder).Append(i%3 == 0) })
			set(9, func() { b.Field(9).(*array.StringBuilder).Append(words[i%len(words)]) })
			set(10, func() { b.Field(10).(*array.BinaryBuilder).Append([]byte(fmt.Sprintf("b%d", i%6))) })
			set(11, func() { b.Field(11).(*array.Date32Builder).Append(arrow.Date32(19000 + i%9)) })
			set(12, func() { b.Field(12).(*array.Date64Builder).Append(arrow.Date64((19000 + i%5) * 86_400_000)) })
			set(13, func() {
				b.Field(13).(*array.TimestampBuilder).Append(arrow.Timestamp(1_704_067_200_000_000 + int64(i%4)))
			})
		}
		rec := b.NewRecordBatch()
		require.NoError(t, w.Write(rec))
		rec.Release()
	}
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())
	return path
}

// TestProfileFile_ArrowColumnarMatchesRecords checks the column-wise path gives exactly the profile
// the record path does, for every scalar type, null, empty string and signed zero.
func TestProfileFile_ArrowColumnarMatchesRecords(t *testing.T) {
	t.Parallel()

	path := writeWideArrow(t, 2500, 400)
	keepEverything := func() (streamio.RowFilter, error) { return keepAll{}, nil }

	want, err := streamio.ProfileFile(context.Background(), path, streamio.WithRowFilter(keepEverything))
	require.NoError(t, err)
	require.Len(t, want.Columns, 14)

	for _, workers := range []int{1, 3} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			t.Parallel()

			got, gotErr := streamio.ProfileFile(context.Background(), path, streamio.WithParallelWorkers(workers))
			require.NoError(t, gotErr)

			assert.Equal(t, want.Records, got.Records)
			assert.ElementsMatch(t, want.Columns, got.Columns)
		})
	}
}

// TestProfileFile_ArrowColumnProjectionMatchesRecords checks naming columns gives the profile the
// record path gives for the same columns.
func TestProfileFile_ArrowColumnProjectionMatchesRecords(t *testing.T) {
	t.Parallel()

	path := writeWideArrow(t, 2500, 400)
	keepEverything := func() (streamio.RowFilter, error) { return keepAll{}, nil }
	columns := streamio.WithProfileColumns("i64", "word", "ts")

	want, err := streamio.ProfileFile(context.Background(), path, columns, streamio.WithRowFilter(keepEverything))
	require.NoError(t, err)
	require.Len(t, want.Columns, 3)

	got, err := streamio.ProfileFile(context.Background(), path, columns, streamio.WithParallelWorkers(2))
	require.NoError(t, err)

	assert.Equal(t, want.Records, got.Records)
	assert.ElementsMatch(t, want.Columns, got.Columns)
}

// writeEdgeArrow writes columns the wide fixture leaves out: large strings and binaries, a column of
// nothing but nulls, negative dates, an all-true boolean, and batches that are slices of larger ones.
func writeEdgeArrow(t *testing.T) string {
	t.Helper()

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "big", Type: arrow.BinaryTypes.LargeString, Nullable: true},
		{Name: "bigbin", Type: arrow.BinaryTypes.LargeBinary, Nullable: true},
		{Name: "none", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "old", Type: arrow.FixedWidthTypes.Date64, Nullable: true},
		{Name: "yes", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
		{Name: "word", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)

	path := filepath.Join(t.TempDir(), "edge.arrow")
	f, err := os.Create(path)
	require.NoError(t, err)
	w, err := ipc.NewFileWriter(f, ipc.WithSchema(schema))
	require.NoError(t, err)

	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	for i := range 60 {
		if i%5 == 0 {
			b.Field(0).AppendNull()
		} else {
			b.Field(0).(*array.LargeStringBuilder).Append(fmt.Sprintf("L%d", i%7))
		}
		b.Field(1).(*array.BinaryBuilder).Append([]byte{byte(i % 4)})
		b.Field(2).AppendNull()
		b.Field(3).(*array.Date64Builder).Append(arrow.Date64(int64(-3+i%6) * 86_400_000))
		b.Field(4).(*array.BooleanBuilder).Append(true)
		b.Field(5).(*array.StringBuilder).Append([]string{"a", "", "b"}[i%3])
	}
	rec := b.NewRecordBatch()
	defer rec.Release()

	// A whole batch, then slices that start partway through it.
	for _, bounds := range [][2]int64{{0, 60}, {7, 30}, {13, 60}} {
		slice := rec.NewSlice(bounds[0], bounds[1])
		require.NoError(t, w.Write(slice))
		slice.Release()
	}
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())
	return path
}

// TestProfileFile_ArrowColumnarMatchesRecordsOnEdgeCases covers large variants, sliced batches,
// negative dates, an all-null column and an all-true boolean.
func TestProfileFile_ArrowColumnarMatchesRecordsOnEdgeCases(t *testing.T) {
	t.Parallel()

	path := writeEdgeArrow(t)
	keepEverything := func() (streamio.RowFilter, error) { return keepAll{}, nil }

	want, err := streamio.ProfileFile(context.Background(), path, streamio.WithRowFilter(keepEverything))
	require.NoError(t, err)
	require.Len(t, want.Columns, 6)

	for _, workers := range []int{1, 3} {
		got, gotErr := streamio.ProfileFile(context.Background(), path, streamio.WithParallelWorkers(workers))
		require.NoError(t, gotErr)

		assert.Equal(t, want.Records, got.Records, "workers=%d", workers)
		assert.ElementsMatch(t, want.Columns, got.Columns, "workers=%d", workers)
	}
}
