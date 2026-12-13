package profile_test

import (
	"encoding/binary"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/internal/formatio"
	"github.com/AlexAslan/streamio/internal/profile"
)

// decimalRenderer renders an 8-byte little-endian key as a decimal, and any other key as itself.
type decimalRenderer struct{}

func (decimalRenderer) AppendKey(dst, key []byte) []byte {
	if len(key) == 8 {
		return strconv.AppendInt(dst, int64(binary.LittleEndian.Uint64(key)), 10)
	}
	return append(dst, key...)
}

// parityRenderer renders every fixed key as "even" or "odd", so distinct raw keys share a text.
type parityRenderer struct{}

func (parityRenderer) AppendKey(dst, key []byte) []byte {
	if binary.LittleEndian.Uint64(key)%2 == 0 {
		return append(dst, "even"...)
	}
	return append(dst, "odd"...)
}

func bytesColumn(name string, values ...string) formatio.Column {
	col := formatio.Column{Name: name, Render: decimalRenderer{}, Offsets: []uint32{0}, Rows: len(values)}
	for _, v := range values {
		col.Data = append(col.Data, v...)
		col.Offsets = append(col.Offsets, uint32(len(col.Data)))
	}
	return col
}

func TestCollector_ConsumeColumn_FixedAndBytes(t *testing.T) {
	t.Parallel()

	set := profile.NewSet(profile.Config{})
	c, err := set.NewCollector()
	require.NoError(t, err)

	require.NoError(t, c.ConsumeColumn(formatio.Column{
		Name: "n", Render: decimalRenderer{}, Fixed: []uint64{7, 7, 9}, Rows: 4, Nulls: 1,
	}))
	// An empty string is present but empty: it is not counted, and not a value.
	require.NoError(t, c.ConsumeColumn(bytesColumn("s", "a", "", "a", "b")))
	c.CountRows(4)

	got := cols(set.Merge())
	assert.Equal(t, int64(3), got["n"].NonEmpty)
	assert.Equal(t, "7", got["n"].TopValues[0].Value)
	assert.Equal(t, int64(2), got["n"].TopValues[0].Count)
	assert.Equal(t, int64(3), got["s"].NonEmpty)
	assert.Equal(t, int64(2), got["s"].Distinct)
	assert.Equal(t, "a", got["s"].TopValues[0].Value)
}

func TestCollector_ConsumeColumn_WeightedKeysCountTheirWeight(t *testing.T) {
	t.Parallel()

	set := profile.NewSet(profile.Config{})
	c, err := set.NewCollector()
	require.NoError(t, err)

	require.NoError(t, c.ConsumeColumn(formatio.Column{
		Name: "n", Render: decimalRenderer{}, Fixed: []uint64{1, 2}, Weights: []int64{5, 3}, Rows: 8,
	}))
	weighted := bytesColumn("s", "x", "", "y")
	weighted.Weights = []int64{4, 2, 1}
	require.NoError(t, c.ConsumeColumn(weighted))
	c.CountRows(8)

	got := cols(set.Merge())
	assert.Equal(t, int64(8), got["n"].NonEmpty)
	assert.Equal(t, int64(5), got["n"].TopValues[0].Count)
	assert.Equal(t, int64(5), got["s"].NonEmpty, "the weight of the empty string is not counted")
	assert.Equal(t, "x", got["s"].TopValues[0].Value)
}

func TestSet_ColumnsThatRenderAlikeAreCountedTogether(t *testing.T) {
	t.Parallel()

	set := profile.NewSet(profile.Config{})
	first, err := set.NewCollector()
	require.NoError(t, err)
	second, err := set.NewCollector()
	require.NoError(t, err)

	for _, c := range []*profile.Collector{first, second} {
		require.NoError(t, c.ConsumeColumn(formatio.Column{
			Name: "n", Render: parityRenderer{}, Fixed: []uint64{2, 4, 3}, Rows: 3,
		}))
		c.CountRows(3)
	}

	got := cols(set.Merge())["n"]
	assert.Equal(t, int64(2), got.Distinct)
	assert.Equal(t, "even", got.TopValues[0].Value)
	assert.Equal(t, int64(4), got.TopValues[0].Count)
	assert.Equal(t, "odd", got.TopValues[1].Value)
	assert.Equal(t, int64(2), got.TopValues[1].Count)
}

func TestCollector_ConsumeColumn_RejectsAColumnChangingKind(t *testing.T) {
	t.Parallel()

	set := profile.NewSet(profile.Config{})
	c, err := set.NewCollector()
	require.NoError(t, err)

	require.NoError(t, c.ConsumeColumn(formatio.Column{Name: "n", Render: decimalRenderer{}, Fixed: []uint64{1}, Rows: 1}))
	require.Error(t, c.ConsumeColumn(bytesColumn("n", "text")))
}

func TestCollector_ConsumeColumn_HonorsTheColumnFilter(t *testing.T) {
	t.Parallel()

	set := profile.NewSet(profile.Config{Columns: []string{"keep"}})
	c, err := set.NewCollector()
	require.NoError(t, err)

	require.NoError(t, c.ConsumeColumn(bytesColumn("keep", "a")))
	require.NoError(t, c.ConsumeColumn(bytesColumn("drop", "b")))
	c.CountRows(1)

	assert.Equal(t, []string{"keep"}, names(set.Merge()))
}

func TestCollector_ConsumeColumn_AnAllNullColumnIsStillReported(t *testing.T) {
	t.Parallel()

	set := profile.NewSet(profile.Config{})
	c, err := set.NewCollector()
	require.NoError(t, err)

	require.NoError(t, c.ConsumeColumn(formatio.Column{Name: "n", Render: decimalRenderer{}, Rows: 5, Nulls: 5}))
	c.CountRows(5)

	got := cols(set.Merge())
	require.Contains(t, got, "n")
	assert.Zero(t, got["n"].NonEmpty)
}

func TestCollector_ConsumeColumn_IgnoresKeysWithNoWeight(t *testing.T) {
	t.Parallel()

	set := profile.NewSet(profile.Config{MaxDistinct: 2})
	c, err := set.NewCollector()
	require.NoError(t, err)

	// Enough keys to saturate the counter, so a zero weight would reach the ordering by count.
	require.NoError(t, c.ConsumeColumn(formatio.Column{
		Name: "n", Render: decimalRenderer{}, Rows: 12,
		Fixed: []uint64{1, 2, 3, 4, 5, 6}, Weights: []int64{4, 0, 3, -2, 0, 5},
	}))
	c.CountRows(12)

	got := cols(set.Merge())["n"]
	assert.Equal(t, int64(12), got.NonEmpty)
	assert.Equal(t, "6", got.TopValues[0].Value)
}
