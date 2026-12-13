package parquetio_test

import (
	"context"
	"errors"
	"io"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/internal/formatio"
	"github.com/AlexAslan/streamio/internal/options"
	"github.com/AlexAslan/streamio/internal/parquetio"
)

func TestColumnDecoder_ReadsEveryRowGroupOnce(t *testing.T) {
	t.Parallel()

	const rows, rowGroupSize = 1000, 300
	path := writeParquetWithRowGroups(t, rows, rowGroupSize)
	src := openSource(t, path)

	dec, err := parquetio.NewColumnDecoder(options.New(), src)
	require.NoError(t, err)
	t.Cleanup(func() { _ = dec.Close() })

	var total int64
	var units int
	columns := map[string]int{}
	for {
		n, nextErr := dec.NextUnit(context.Background(), func(c formatio.Column) error {
			columns[c.Name]++
			return nil
		})
		if errors.Is(nextErr, io.EOF) {
			break
		}
		require.NoError(t, nextErr)
		total += n
		units++
	}

	assert.Equal(t, int64(rows), total)
	assert.Equal(t, 4, units)
	assert.NotEmpty(t, columns)
}

func TestColumnDecoder_SplitSharesTheRowGroups(t *testing.T) {
	t.Parallel()

	path := writeParquetWithRowGroups(t, 1000, 100)
	dec, err := parquetio.NewColumnDecoder(options.New(), openSource(t, path))
	require.NoError(t, err)

	splittable, ok := dec.(formatio.SplittableColumnDecoder)
	require.True(t, ok)
	decoders := splittable.Split(4)
	require.Len(t, decoders, 4)

	var total int64
	for _, d := range decoders {
		for {
			n, nextErr := d.NextUnit(context.Background(), func(formatio.Column) error { return nil })
			if errors.Is(nextErr, io.EOF) {
				break
			}
			require.NoError(t, nextErr)
			total += n
		}
	}
	assert.Equal(t, int64(1000), total, "every row group is read exactly once across the decoders")
}

func TestColumnDecoder_DeclinesAMapColumn(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "map.parquet")
	writeParquetRows(t, path, []benchMapRow{{Attributes: map[string]string{"k": "v"}, Name: "a", ID: 1}})

	_, err := parquetio.NewColumnDecoder(options.New(), openSource(t, path))

	require.ErrorIs(t, err, formatio.ErrNotColumnar)
}
