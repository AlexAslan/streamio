package streamio_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/record"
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

// valueText renders a value and everything nested in it, so lists and structs are compared whole.
func valueText(v record.Value) string {
	switch v.Kind {
	case record.KindMap:
		var sb strings.Builder
		sb.WriteString("{")
		for _, f := range v.Map {
			fmt.Fprintf(&sb, "%s:%s,", f.Name, valueText(f.Value))
		}
		return sb.String() + "}"
	case record.KindList:
		var sb strings.Builder
		sb.WriteString("[")
		for _, e := range v.List {
			sb.WriteString(valueText(e) + ",")
		}
		return sb.String() + "]"
	case record.KindNull:
		return "null"
	case record.KindBool, record.KindInt64, record.KindFloat64, record.KindBytes:
		text, _ := v.AppendText(nil)
		return fmt.Sprintf("%d:%d:%s", v.Kind, v.Semantic, text)
	}
	return "?"
}

// nestedRows renders every row as text with its lists and structs in full. A null column is left out, as
// the column path leaves it out of a rebuilt record.
func nestedRows(rec record.Record) string {
	var sb strings.Builder
	for _, f := range rec {
		if f.Value.IsNull() {
			continue
		}
		fmt.Fprintf(&sb, "%s=%s;", f.Name, valueText(f.Value))
	}
	return sb.String()
}

type nestedCollectors struct {
	rows []string
	mu   sync.Mutex
}

func (c *nestedCollectors) Consume(batch []record.Record) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, rec := range batch {
		c.rows = append(c.rows, nestedRows(rec))
	}
	return nil
}

func (c *nestedCollectors) ConsumeBatch(batch record.Batch) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var rec record.Record
	for i := range batch.Rows {
		rec = batch.AppendRow(rec[:0], i)
		c.rows = append(c.rows, nestedRows(rec))
	}
	return nil
}

// writeArrowNestedFile writes rows with lists of strings and integers, a struct holding a list, and
// a list of structs, with nulls at every level, across record batches of perBatch rows.
func writeArrowNestedFile(t *testing.T, n, perBatch int) string {
	t.Helper()

	info := arrow.StructOf(
		arrow.Field{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		arrow.Field{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
		arrow.Field{Name: "ratio", Type: arrow.PrimitiveTypes.Float32, Nullable: true},
		arrow.Field{Name: "labels", Type: arrow.ListOf(arrow.BinaryTypes.String), Nullable: true},
	)
	pair := arrow.StructOf(
		arrow.Field{Name: "k", Type: arrow.BinaryTypes.String},
		arrow.Field{Name: "v", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	)
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "tags", Type: arrow.ListOf(arrow.BinaryTypes.String), Nullable: true},
		{Name: "nums", Type: arrow.ListOf(arrow.PrimitiveTypes.Int32), Nullable: true},
		{Name: "info", Type: info, Nullable: true},
		{Name: "pairs", Type: arrow.ListOf(pair), Nullable: true},
		{Name: "msg", Type: arrow.BinaryTypes.String},
	}, nil)

	path := filepath.Join(t.TempDir(), "nested.arrow")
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
		appendStrings(b.Field(1).(*array.ListBuilder), i)
		appendInts(b.Field(2).(*array.ListBuilder), i)
		appendInfo(b.Field(3).(*array.StructBuilder), i)
		appendPairs(b.Field(4).(*array.ListBuilder), i)
		b.Field(5).(*array.StringBuilder).Append(fmt.Sprintf("m%d", i))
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

// appendStrings appends row i of a list of strings: null, empty, or a few strings with some null.
func appendStrings(lb *array.ListBuilder, i int) {
	sb := lb.ValueBuilder().(*array.StringBuilder)
	switch {
	case i%5 == 0:
		lb.AppendNull()
	case i%7 == 0:
		lb.Append(true) // an empty list
	default:
		lb.Append(true)
		for k := range i % 4 {
			if (i+k)%6 == 0 {
				sb.AppendNull()
			} else {
				sb.Append(fmt.Sprintf("t%d", (i+k)%9))
			}
		}
	}
}

func appendInts(nums *array.ListBuilder, i int) {
	if i%4 == 0 {
		nums.AppendNull()
		return
	}
	nums.Append(true)
	for k := range i % 5 {
		nums.ValueBuilder().(*array.Int32Builder).Append(int32(i*10 + k))
	}
}

func appendInfo(sb *array.StructBuilder, i int) {
	if i%6 == 0 {
		sb.AppendNull()
		return
	}
	sb.Append(true)
	sb.FieldBuilder(0).(*array.Int64Builder).Append(int64(i))
	if i%3 == 0 {
		sb.FieldBuilder(1).(*array.StringBuilder).AppendNull()
	} else {
		sb.FieldBuilder(1).(*array.StringBuilder).Append(fmt.Sprintf("n%d", i))
	}
	sb.FieldBuilder(2).(*array.Float32Builder).Append(float32(i) / 10)
	appendStrings(sb.FieldBuilder(3).(*array.ListBuilder), i+1)
}

func appendPairs(pairs *array.ListBuilder, i int) {
	if i%9 == 0 {
		pairs.AppendNull()
		return
	}
	pairs.Append(true)
	pb := pairs.ValueBuilder().(*array.StructBuilder)
	for k := range i % 3 {
		pb.Append(true)
		pb.FieldBuilder(0).(*array.StringBuilder).Append(fmt.Sprintf("k%d", k))
		if (i+k)%4 == 0 {
			pb.FieldBuilder(1).(*array.Int64Builder).AppendNull()
		} else {
			pb.FieldBuilder(1).(*array.Int64Builder).Append(int64(i + k))
		}
	}
}

// TestConsumeColumns_ArrowNested checks lists and structs read column by column give the rows the record
// path gives, with record batches and consumer batches that cut through them at every offset.
func TestConsumeColumns_ArrowNested(t *testing.T) {
	const rows = 700
	path := writeArrowNestedFile(t, rows, 250)

	for _, workers := range []int{1, 3} {
		for _, batch := range []int{1, 7, 100, 100_000} {
			opts := []streamio.Option{streamio.WithParallelWorkers(workers), streamio.WithBatchSize(batch)}
			var want, got nestedCollectors
			_, err := streamio.ConsumeFile(context.Background(), path, func() (streamio.RecordConsumer, error) {
				return &want, nil
			}, opts...)
			require.NoError(t, err)
			err = streamio.ConsumeColumns(context.Background(), path, func() (streamio.ColumnConsumer, error) {
				return &got, nil
			}, opts...)
			require.NoError(t, err, "workers %d batch %d", workers, batch)

			slices.Sort(want.rows)
			slices.Sort(got.rows)
			require.Len(t, got.rows, rows)
			assert.Equal(t, want.rows, got.rows, "workers %d batch %d", workers, batch)
		}
	}
}

// TestConsumeColumns_ArrowMapInAStruct checks a map inside a struct is still read as records.
func TestConsumeColumns_ArrowMapInAStruct(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{
		Name: "s", Type: arrow.StructOf(arrow.Field{
			Name: "m", Type: arrow.MapOf(arrow.BinaryTypes.String, arrow.BinaryTypes.String),
		}),
	}}, nil)
	path := filepath.Join(t.TempDir(), "mapinstruct.arrow")
	f, err := os.Create(path)
	require.NoError(t, err)
	w, err := ipc.NewFileWriter(f, ipc.WithSchema(schema))
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())

	err = streamio.ConsumeColumns(context.Background(), path, func() (streamio.ColumnConsumer, error) {
		return &nestedCollectors{}, nil
	})
	assert.ErrorIs(t, err, streamio.ErrNotColumnar)
}
