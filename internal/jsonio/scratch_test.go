//nolint:testpackage // tests the unexported slab and nestScratch.
package jsonio

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/record"
)

// nestedDocs mixes empty containers, containers inside containers of the other kind, escapes and
// scalars after nested values, which is what makes the work stacks interleave.
func nestedDocs() []string {
	return []string{
		`{"a":{},"b":[],"c":1}`,
		`{"o":{"x":1,"y":{"z":[1,2,{"w":"deep"}]},"s":"tail"},"after":true}`,
		`{"l":[[1,2],[3,[4,5]],{"k":"v"},[]],"n":null}`,
		`{"e":"line\nbreak","m":{"q\"uote":"esc\\aped"},"f":1.5}`,
		`{"only":{"one":{"two":{"three":[{"four":4}]}}}}`,
	}
}

// TestObjectDecoder_BatchScratchMatchesPlainDecoding checks that decoding through the batch
// scratch gives exactly what plain allocation gives, with a whole batch held at once and across
// batches that reuse the scratch.
func TestObjectDecoder_BatchScratchMatchesPlainDecoding(t *testing.T) {
	docs := nestedDocs()
	plain := NewObjectDecoder()
	want := make([]record.Record, len(docs))
	for i, doc := range docs {
		var err error
		want[i], err = plain.Decode(nil, []byte(doc))
		require.NoError(t, err)
	}

	rd := &recordDecoder{json: NewObjectDecoder()}
	rd.wireScratch()
	batch := make([]record.Record, len(docs))

	for round := range 3 {
		rd.BeginBatch()
		for i, doc := range docs {
			var err error
			batch[i], err = rd.json.Decode(batch[i], []byte(doc))
			require.NoError(t, err)
		}
		// Compared only after the whole batch is decoded, so a later record that clobbered an
		// earlier one's nested values would show.
		for i := range docs {
			assert.Equal(t, want[i], batch[i], "round %d, doc %d: %s", round, i, docs[i])
		}
	}
}

// TestObjectDecoder_BatchScratchErrorLeavesDecoderUsable checks a malformed nested document does
// not leave stale entries on the work stacks for the next document.
func TestObjectDecoder_BatchScratchErrorLeavesDecoderUsable(t *testing.T) {
	rd := &recordDecoder{json: NewObjectDecoder()}
	rd.wireScratch()

	_, err := rd.json.Decode(nil, []byte(`{"a":{"b":[1,2,{"c":}]},"d":1}`))
	require.Error(t, err)

	rec, err := rd.json.Decode(nil, []byte(`{"a":{"b":[7]}}`))
	require.NoError(t, err)
	require.Len(t, rec, 1)
	require.Len(t, rec[0].Value.Map, 1)
	require.Len(t, rec[0].Value.Map[0].Value.List, 1)
	assert.Equal(t, int64(7), rec[0].Value.Map[0].Value.List[0].I64)
}

func TestSlab_CopyOfSurvivesGrowthAndReuses(t *testing.T) {
	var s slab[int]

	first := s.copyOf([]int{1, 2, 3})
	big := make([]int, slabBlockLen*2)
	for i := range big {
		big[i] = i
	}
	second := s.copyOf(big) // larger than any block, so it forces a new one.
	third := s.copyOf([]int{9})

	assert.Equal(t, []int{1, 2, 3}, first)
	assert.Equal(t, big, second)
	assert.Equal(t, []int{9}, third)

	s.reset()
	again := s.copyOf([]int{4, 5})
	assert.Equal(t, []int{4, 5}, again)
	assert.Same(t, &first[0], &again[0], "reset should hand the first block's memory out again")
}
