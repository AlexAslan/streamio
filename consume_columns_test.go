package streamio_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/record"
)

//nolint:govet // The field order is the file's column order.
type columnsRow struct {
	Opt   *string  `parquet:"opt,optional"`
	OptN  *int64   `parquet:"optn,optional"`
	Time  int64    `parquet:"time,timestamp(millisecond)"`
	Msg   string   `parquet:"msg"`
	Svc   string   `parquet:"svc,dict"`
	F32   float32  `parquet:"f32"`
	U32   uint32   `parquet:"u32"`
	I32   int32    `parquet:"i32"`
	Day   int32    `parquet:"day,date"`
	Score float64  `parquet:"score"`
	OK    bool     `parquet:"ok"`
	Pad   [4]byte  `parquet:"pad"`
	_     struct{} `parquet:"-"`
}

func writeColumnsFile(t *testing.T, n int, groupRows int64) string {
	t.Helper()
	return writeColumnsFileWith(t, n, parquetgo.MaxRowsPerRowGroup(groupRows))
}

func writeColumnsFileWith(t *testing.T, n int, opts ...parquetgo.WriterOption) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "rows.parquet")
	f, err := os.Create(path)
	require.NoError(t, err)
	w := parquetgo.NewGenericWriter[columnsRow](f, opts...)
	for i := range n {
		r := columnsRow{
			Time: 1_704_067_200_000 + int64(i), Msg: fmt.Sprintf("m%d", i), Svc: fmt.Sprintf("s%d", i%3),
			F32: float32(i) / 10, U32: uint32(i) * 1_000_000, I32: int32(-i), Day: int32(19000 + i%30),
			Score: float64(i) / 3, OK: i%2 == 0, Pad: [4]byte{byte(i), 1, 2, 3},
		}
		if i%3 != 0 {
			s := fmt.Sprintf("opt%d", i)
			r.Opt = &s
		}
		if i%4 == 0 {
			v := int64(i)
			r.OptN = &v
		}
		_, err = w.Write([]columnsRow{r})
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())
	return path
}

// rowText renders a record the same way whichever path built it.
func rowText(rec record.Record) string {
	var sb strings.Builder
	for _, f := range rec {
		if f.Value.IsNull() {
			continue
		}
		if f.Value.Kind == record.KindMap {
			fmt.Fprintf(&sb, "%s={", f.Name)
			for _, e := range f.Value.Map {
				text, _ := e.Value.AppendText(nil)
				fmt.Fprintf(&sb, "%s=%s,", e.Name, text)
			}
			sb.WriteString("};")
			continue
		}
		text, _ := f.Value.AppendText(nil)
		fmt.Fprintf(&sb, "%s=%d:%d:%s;", f.Name, f.Value.Kind, f.Value.Semantic, text)
	}
	return sb.String()
}

type recordsCollector struct {
	mu   *sync.Mutex
	rows *[]string
}

func (c recordsCollector) Consume(batch []record.Record) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, rec := range batch {
		*c.rows = append(*c.rows, rowText(rec))
	}
	return nil
}

type batchCollector struct {
	mu   *sync.Mutex
	rows *[]string
}

func (c batchCollector) ConsumeBatch(batch record.Batch) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var rec record.Record
	for i := range batch.Rows {
		rec = batch.AppendRow(rec[:0], i)
		*c.rows = append(*c.rows, rowText(rec))
	}
	return nil
}

func TestConsumeColumns_MatchesRecords(t *testing.T) {
	for _, workers := range []int{1, 4} {
		for _, batch := range []int{7, 1000} {
			t.Run(fmt.Sprintf("workers=%d batch=%d", workers, batch), func(t *testing.T) {
				path := writeColumnsFile(t, 2500, 700)
				opts := []streamio.Option{streamio.WithParallelWorkers(workers), streamio.WithBatchSize(batch)}

				var mu sync.Mutex
				var want, got []string
				_, err := streamio.ConsumeFile(context.Background(), path, func() (streamio.RecordConsumer, error) {
					return recordsCollector{&mu, &want}, nil
				}, opts...)
				require.NoError(t, err)

				err = streamio.ConsumeColumns(context.Background(), path, func() (streamio.ColumnConsumer, error) {
					return batchCollector{&mu, &got}, nil
				}, opts...)
				require.NoError(t, err)

				slices.Sort(want)
				slices.Sort(got)
				require.Len(t, got, 2500)
				assert.Equal(t, want, got)
			})
		}
	}
}

// TestConsumeColumns_SmallPages reads a file whose pages are far smaller than a batch, so batches
// start and end part way through pages.
func TestConsumeColumns_SmallPages(t *testing.T) {
	path := writeColumnsFileWith(t, 3000, parquetgo.MaxRowsPerRowGroup(1100), parquetgo.PageBufferSize(256))
	for _, batch := range []int{1, 13, 500, 5000} {
		var mu sync.Mutex
		var want, got []string
		opts := []streamio.Option{streamio.WithParallelWorkers(2), streamio.WithBatchSize(batch)}
		_, err := streamio.ConsumeFile(context.Background(), path, func() (streamio.RecordConsumer, error) {
			return recordsCollector{&mu, &want}, nil
		}, opts...)
		require.NoError(t, err)
		err = streamio.ConsumeColumns(context.Background(), path, func() (streamio.ColumnConsumer, error) {
			return batchCollector{&mu, &got}, nil
		}, opts...)
		require.NoError(t, err)

		slices.Sort(want)
		slices.Sort(got)
		require.Len(t, got, 3000, "batch %d", batch)
		assert.Equal(t, want, got, "batch %d", batch)
	}
}

func TestConsumeColumns_Arrow(t *testing.T) {
	const rows = 1500
	path := writeWideArrow(t, rows, 400)
	for _, workers := range []int{1, 3} {
		for _, batch := range []int{1, 7, 1000, 100_000} {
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
			require.NoError(t, err)

			slices.Sort(want)
			slices.Sort(got)
			require.Len(t, got, rows, "workers %d batch %d", workers, batch)
			assert.Equal(t, want, got, "workers %d batch %d", workers, batch)
		}
	}
}

func TestConsumeColumns_NotColumnar(t *testing.T) {
	ctx := context.Background()
	newConsumer := func() (streamio.ColumnConsumer, error) { return batchCollector{&sync.Mutex{}, new([]string)}, nil }

	ndjson := filepath.Join(t.TempDir(), "a.ndjson")
	require.NoError(t, os.WriteFile(ndjson, []byte("{\"a\":1}\n"), 0o600))
	require.ErrorIs(t, streamio.ConsumeColumns(ctx, ndjson, newConsumer), streamio.ErrNotColumnar)

	// A filter works on records, so it rules the column path out even for Parquet.
	path := writeColumnsFile(t, 10, 10)
	filtered := streamio.ConsumeColumns(ctx, path, newConsumer, streamio.WithRowFilter(nil))
	require.ErrorIs(t, filtered, streamio.ErrNotColumnar)
}

//nolint:govet // The field order is the file's column order.
type mapsRow struct {
	Time  int64             `parquet:"time,timestamp(millisecond)"`
	Msg   string            `parquet:"msg"`
	Attrs map[string]string `parquet:"attrs"`
	Res   map[string]string `parquet:"res"`
	Opt   map[string]string `parquet:"opt,optional"`
	_     struct{}          `parquet:"-"`
}

// writeMapsFile writes rows with maps of every size, including none, so batches and pages start and
// end in the middle of a row's entries.
func writeMapsFile(t *testing.T, n int, opts ...parquetgo.WriterOption) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "maps.parquet")
	f, err := os.Create(path)
	require.NoError(t, err)
	w := parquetgo.NewGenericWriter[mapsRow](f, opts...)
	for i := range n {
		r := mapsRow{
			Time: 1_704_067_200_000 + int64(i), Msg: fmt.Sprintf("m%d", i),
			Res: map[string]string{"svc": fmt.Sprintf("s%d", i%3)},
		}
		if i%5 != 0 {
			r.Attrs = map[string]string{}
			for k := range i % 7 {
				r.Attrs[fmt.Sprintf("k%d", k)] = fmt.Sprintf("v%d", (i+k)%11)
			}
		}
		if i%4 == 1 {
			r.Opt = map[string]string{"a": fmt.Sprintf("x%d", i%2)}
		}
		_, err = w.Write([]mapsRow{r})
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())
	return path
}

func TestConsumeColumns_Maps(t *testing.T) {
	const rows = 2600
	for _, tc := range []struct {
		name string
		opts []parquetgo.WriterOption
	}{
		{"one page", []parquetgo.WriterOption{parquetgo.MaxRowsPerRowGroup(900)}},
		{"small pages", []parquetgo.WriterOption{parquetgo.MaxRowsPerRowGroup(1100), parquetgo.PageBufferSize(200)}},
	} {
		path := writeMapsFile(t, rows, tc.opts...)
		for _, workers := range []int{1, 3} {
			for _, batch := range []int{1, 7, 1000, 100_000} {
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
				require.NoError(t, err, "%s workers %d batch %d", tc.name, workers, batch)

				slices.Sort(want)
				slices.Sort(got)
				require.Len(t, got, rows)
				assert.Equal(t, want, got, "%s workers %d batch %d", tc.name, workers, batch)
			}
		}
	}
}

// TestConsumeColumns_MapNullValues reads a map whose values can be null: an entry with no value is
// left out of the row, where the record path pairs keys and values by position and drops the wrong one.
func TestConsumeColumns_MapNullValues(t *testing.T) {
	schema := parquetgo.NewSchema("row", parquetgo.Group{
		"id": parquetgo.Int(64),
		"m":  parquetgo.Map(parquetgo.String(), parquetgo.Optional(parquetgo.String())),
	})
	path := filepath.Join(t.TempDir(), "nulls.parquet")
	f, err := os.Create(path)
	require.NoError(t, err)
	w := parquetgo.NewGenericWriter[map[string]any](f, schema)
	rows := []map[string]any{
		// One entry with a value: a Go map is written in a random order, which would reorder two.
		{"id": int64(1), "m": map[string]any{"a": "x", "b": nil}},
		{"id": int64(2), "m": map[string]any{}},
		{"id": int64(3), "m": map[string]any{"d": nil}},
		{"id": int64(4), "m": map[string]any{"e": "y"}},
	}
	_, err = w.Write(rows)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())

	var mu sync.Mutex
	var got []string
	err = streamio.ConsumeColumns(context.Background(), path, func() (streamio.ColumnConsumer, error) {
		return batchCollector{&mu, &got}, nil
	}, streamio.WithParallelWorkers(1), streamio.WithBatchSize(3))
	require.NoError(t, err)

	slices.Sort(got)
	require.Len(t, got, 4)
	assert.Equal(t, []string{
		"id=2:0:1;m={a=x,};",
		"id=2:0:2;",
		"id=2:0:3;",
		"id=2:0:4;m={e=y,};",
	}, got)
}

// TestConsumeFile_SmallNDJSONUsesEveryWorker checks a file shorter than the default chunk is still
// split across the workers, with every row read once.
func TestConsumeFile_SmallNDJSONUsesEveryWorker(t *testing.T) {
	const rows, workers = 60_000, 4
	var sb strings.Builder
	for i := range rows {
		fmt.Fprintf(&sb, `{"id":%d,"msg":"%s"}`+"\n", i, strings.Repeat("x", 80))
	}
	path := filepath.Join(t.TempDir(), "small.ndjson")
	require.NoError(t, os.WriteFile(path, []byte(sb.String()), 0o600))
	require.Less(t, sb.Len(), 32*1024*1024)

	var consumers, seen atomic.Int64
	_, err := streamio.ConsumeFile(context.Background(), path, func() (streamio.RecordConsumer, error) {
		consumers.Add(1)
		return countConsumer{&seen}, nil
	}, streamio.WithParallelWorkers(workers))
	require.NoError(t, err)

	assert.Equal(t, int64(rows), seen.Load())
	assert.Equal(t, int64(workers), consumers.Load())
}

type countConsumer struct{ n *atomic.Int64 }

func (c countConsumer) Consume(recs []record.Record) error {
	c.n.Add(int64(len(recs)))
	return nil
}
