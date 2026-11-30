package streamio_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio"
)

// foreignWriterRows is the row count of the testdata/foreign_writer_lists_*.parquet fixtures.
const foreignWriterRows = 20_000

// TestProcessFile_ParquetPassthrough_ForeignWriterLists pins raw Parquet passthrough on files that
// parquet-go did not write.
//
// The fixtures were written by arrow-go's pqarrow (schema: id int64, tags list<string> nullable;
// 20,000 rows in one row group, dictionary encoding, snappy, data page v1 and v2 respectively).
// Each is one row group with enough list values that parquet-go's re-encode path splits a batch
// mid-row, and its column metadata lists RLE for the levels next to the real value encoding.
// parquet-go v0.32.1 failed these two ways: a schema derived from such a file reported RLE as the
// column encoding, and a batch split mid-row left the written row group unreadable
// ("malformed data page which does not start at the beginning of a row"). Fixed upstream in
// parquet-go/parquet-go#611, which is why this module no longer pins a fork.
func TestProcessFile_ParquetPassthrough_ForeignWriterLists(t *testing.T) {
	tests := []struct {
		name string
		path string
	}{
		{name: "data page v1", path: "testdata/foreign_writer_lists_v1.parquet"},
		{name: "data page v2", path: "testdata/foreign_writer_lists_v2.parquet"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			is := require.New(t)
			ctx := context.Background()

			// Reference: the generic decode of the source file, one JSON document per row.
			var want [][]byte
			_, err := streamio.ProcessFile(ctx, tt.path, func(_ context.Context, doc []byte) error {
				want = append(want, bytes.Clone(doc))
				return nil
			}, streamio.WithParallelWorkers(1), streamio.WithBatchSize(1))
			is.NoError(err)
			is.Len(want, foreignWriterRows)

			// Passthrough: every dispatched document is a standalone Parquet file for one row group.
			var files [][]byte
			_, err = streamio.ProcessFile(ctx, tt.path, func(_ context.Context, doc []byte) error {
				files = append(files, bytes.Clone(doc))
				return nil
			}, streamio.WithOutputFormat(streamio.FormatParquet), streamio.WithParallelWorkers(1))
			is.NoError(err)
			is.NotEmpty(files)

			// Reading the passthrough output back must yield exactly the reference rows, in order.
			var got [][]byte
			for _, file := range files {
				src := streamio.Source{Reader: bytes.NewReader(file), Size: int64(len(file)), Name: "passthrough"}
				_, err = streamio.ProcessReaderAt(ctx, src, func(_ context.Context, doc []byte) error {
					got = append(got, bytes.Clone(doc))
					return nil
				}, streamio.WithInputFormat(streamio.FormatParquet), streamio.WithParallelWorkers(1), streamio.WithBatchSize(1))
				is.NoError(err)
			}
			is.Equal(want, got)
		})
	}
}
