package parquetio

import (
	"testing"

	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/encoding"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/internal/formatio"
)

//nolint:ireturn // parquet-go only exposes dictionaries through this interface.
func newInt64Dictionary(values ...int64) parquetgo.Dictionary {
	return parquetgo.Int64Type.NewDictionary(0, len(values), encoding.Int64Values(values))
}

func TestFillDictionary_CountsEachUsedEntry(t *testing.T) {
	t.Parallel()

	d := &columnDecoder{}
	var col formatio.Column

	err := d.fillDictionary(&col, newInt64Dictionary(10, 20, 30), []int32{2, 0, 2, 2}, parquetgo.Int64)

	require.NoError(t, err)
	assert.Equal(t, []uint64{30, 10}, col.Fixed)
	assert.Equal(t, []int64{3, 1}, col.Weights)
	assert.Nil(t, col.Offsets)
}

func TestFillDictionary_RejectsAnIndexOutsideTheDictionary(t *testing.T) {
	t.Parallel()

	for _, bad := range []int32{-1, 3} {
		d := &columnDecoder{}
		var col formatio.Column

		err := d.fillDictionary(&col, newInt64Dictionary(10, 20, 30), []int32{0, 1, bad}, parquetgo.Int64)

		require.ErrorIs(t, err, errCorruptDictionary, "index %d", bad)

		// The scratch counts are clean again, so the next page is not skewed by the bad one.
		col = formatio.Column{}
		require.NoError(t, d.fillDictionary(&col, newInt64Dictionary(10, 20, 30), []int32{1}, parquetgo.Int64))
		assert.Equal(t, []int64{1}, col.Weights)
	}
}
