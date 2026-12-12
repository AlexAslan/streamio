package parquetio

import (
	"testing"

	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/record"
)

// TestVector_DictionaryFallsBackToPlain covers a column chunk that starts dictionary-encoded and
// switches to plain pages, which parquet-go never writes but other writers do.
func TestVector_DictionaryFallsBackToPlain(t *testing.T) {
	d := &dictionary{id: 7, data: []byte("redblue"), offs: []uint32{0, 3, 7}}
	cur := &pageCursor{dict: d, meta: columnMeta{kind: parquetgo.ByteArray}}

	var v vector
	v.reset()
	v.valid = []bool{false, true, true}
	v.hasNull = true
	cur.appendNull(&v)
	cur.appendDictValue(&v, 1)
	cur.appendDictValue(&v, 0)
	require.Equal(t, modeDict, v.mode)

	col := v.column(record.Column{Kind: record.KindBytes})
	require.True(t, col.Dictionary())
	assert.Equal(t, uint64(7), col.DictID)
	assert.Equal(t, "blue", string(col.Value(1).Str))

	// A plain value arrives: the dictionary rows become plain strings and nothing is lost.
	v.valid = append(v.valid, true)
	cur.plain(&v, []byte("green"))
	col = v.column(record.Column{Kind: record.KindBytes})
	require.False(t, col.Dictionary())
	assert.True(t, col.IsNull(0))
	assert.Equal(t, "blue", string(col.Value(1).Str))
	assert.Equal(t, "red", string(col.Value(2).Str))
	assert.Equal(t, "green", string(col.Value(3).Str))
}

// TestVector_TwoDictionariesInOneBatch covers a batch that spans a change of dictionary.
func TestVector_TwoDictionariesInOneBatch(t *testing.T) {
	a := &dictionary{id: 1, data: []byte("ab"), offs: []uint32{0, 1, 2}}
	b := &dictionary{id: 2, data: []byte("cd"), offs: []uint32{0, 1, 2}}

	var v vector
	v.reset()
	v.valid = []bool{true, true}
	(&pageCursor{dict: a, meta: columnMeta{kind: parquetgo.ByteArray}}).appendDictValue(&v, 1)
	(&pageCursor{dict: b, meta: columnMeta{kind: parquetgo.ByteArray}}).appendDictValue(&v, 0)

	col := v.column(record.Column{Kind: record.KindBytes})
	require.False(t, col.Dictionary())
	assert.Equal(t, "b", string(col.Value(0).Str))
	assert.Equal(t, "c", string(col.Value(1).Str))
}
