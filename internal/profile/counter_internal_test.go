package profile

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func countOf(c *counter, key string) (int64, bool) {
	e, _ := c.find(hashOf([]byte(key)), []byte(key))
	if e < 0 {
		return 0, false
	}
	return c.n[e], true
}

// TestCounter_ExactMatchesAMap checks the counter agrees with a plain map while under its limit,
// across enough keys to force the table to grow several times.
func TestCounter_ExactMatchesAMap(t *testing.T) {
	t.Parallel()

	rng := rand.New(rand.NewPCG(1, 2))
	c := newCounter(100_000)
	want := map[string]int64{}
	for range 200_000 {
		key := fmt.Sprintf("key-%d", rng.IntN(30_000))
		c.add([]byte(key))
		want[key]++
	}

	assert.False(t, c.approximate())
	require.Equal(t, len(want), c.size())
	for key, n := range want {
		got, ok := countOf(&c, key)
		require.True(t, ok, key)
		require.Equal(t, n, got, key)
	}
}

// TestCounter_SpaceSavingKeepsItsGuarantees checks, past the limit and with keys of varying length
// (so evicted slots are both reused and outgrown), that no tracked count is below the truth, none is
// above it by more than its over-count, and the counts still total every sighting.
func TestCounter_SpaceSavingKeepsItsGuarantees(t *testing.T) {
	t.Parallel()

	rng := rand.New(rand.NewPCG(3, 4))
	const limit = 500
	c := newCounter(limit)
	truth := map[string]int64{}
	var total int64
	for range 300_000 {
		// A few hot keys over a long tail of short and long ones.
		var key string
		if rng.IntN(4) == 0 {
			key = fmt.Sprintf("hot-%d", rng.IntN(5))
		} else {
			key = fmt.Sprintf("tail-%d-%s", rng.IntN(100_000), string(make([]byte, rng.IntN(70))))
		}
		c.add([]byte(key))
		truth[key]++
		total++
	}

	require.True(t, c.approximate())
	assert.Equal(t, limit, c.size())

	var sum int64
	for e := range c.n {
		key := string(c.key(int32(e)))
		sum += c.n[e]
		assert.GreaterOrEqual(t, c.n[e], truth[key], key)
		assert.LessOrEqual(t, c.n[e]-c.over[e], truth[key], key)
	}
	assert.Equal(t, total, sum)

	for i := range 5 {
		_, ok := countOf(&c, fmt.Sprintf("hot-%d", i))
		assert.True(t, ok, "a frequent key must survive eviction")
	}
}

// TestCounter_EveryEntryStaysFindable checks the slots still reach every entry after many
// evictions, which shift entries around inside the table.
func TestCounter_EveryEntryStaysFindable(t *testing.T) {
	t.Parallel()

	c := newCounter(64)
	for i := range 20_000 {
		c.add([]byte(fmt.Sprintf("k%d", i)))
	}

	for e := range c.n {
		found, _ := c.find(c.hashes[e], c.key(int32(e)))
		require.Equal(t, int32(e), found)
	}
}

// TestCounter_CompactsAbandonedKeySpace checks growing keys do not grow the arena without bound.
func TestCounter_CompactsAbandonedKeySpace(t *testing.T) {
	t.Parallel()

	c := newCounter(100)
	for i := range 200_000 {
		// Each key is longer than the last, so every eviction abandons the victim's slot.
		c.add([]byte(fmt.Sprintf("%0*d", 16+i%1500, i)))
	}

	var live int
	for e := range c.n {
		live += int(c.caps[e])
	}
	assert.Equal(t, live+c.waste, len(c.arena))
	assert.Less(t, len(c.arena), 8*live+compactMinArena*2, "arena kept far more than the live keys need")
}
