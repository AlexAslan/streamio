package profile

import (
	"fmt"
	"math/rand/v2"
	"strconv"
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
	assert.Len(t, c.arena, live+c.waste)
	assert.Less(t, len(c.arena), 3*live+compactMinArena*2, "arena kept far more than the live keys need")
}

// checkRanks fails unless the stream summary agrees with the counts: every entry sits in the bucket
// for its count, buckets rise strictly, and the lowest bucket holds the smallest count.
func checkRanks(t *testing.T, c *counter) {
	t.Helper()

	seen := 0
	prevCount := int64(-1)
	for b := c.ranks.lowest; b >= 0; b = c.ranks.up[b] {
		require.Greater(t, c.ranks.count[b], prevCount, "buckets must rise strictly")
		prevCount = c.ranks.count[b]
		for e := c.ranks.head[b]; e >= 0; e = c.ranks.next[e] {
			require.Equal(t, b, c.ranks.bucket[e])
			require.Equal(t, c.ranks.count[b], c.n[e])
			seen++
		}
	}
	require.Equal(t, c.size(), seen, "every entry is in exactly one bucket")

	minCount := c.n[0]
	for _, n := range c.n {
		minCount = min(minCount, n)
	}
	require.Equal(t, minCount, c.floor())
}

func TestCounter_RanksStayConsistentWithWeightedAdds(t *testing.T) {
	t.Parallel()

	c := newCounter(50)
	state := uint64(88172645463325252)
	for i := range 20_000 {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		key := []byte(strconv.Itoa(int(state % 400)))
		// Mostly small weights, with the occasional big jump past several buckets.
		weight := int64(state>>20%7) + 1
		if state>>40%11 == 0 {
			weight += int64(state >> 44 % 900)
		}
		c.addN(key, weight)
		if i > 100 && i%97 == 0 {
			checkRanks(t, &c)
		}
	}
	checkRanks(t, &c)
}

// BenchmarkCounter_SaturatedUnique counts keys that are all different into a counter that is
// already full, which is the worst case for eviction.
func BenchmarkCounter_SaturatedUnique(b *testing.B) {
	keys := make([][]byte, 1<<20)
	for i := range keys {
		keys[i] = []byte("key-" + strconv.Itoa(i))
	}

	c := newCounter(100_000)
	for _, k := range keys[:200_000] {
		c.add(k)
	}

	b.ReportAllocs()
	i := 200_000
	for b.Loop() {
		c.add(keys[i%len(keys)])
		i++
	}
}

// BenchmarkCounter_SaturatedSkewed counts a skewed stream into a full counter, where a few keys are
// hot and the rest are one-offs.
func BenchmarkCounter_SaturatedSkewed(b *testing.B) {
	keys := make([][]byte, 1<<20)
	for i := range keys {
		keys[i] = []byte("key-" + strconv.Itoa(i))
	}

	c := newCounter(100_000)
	state := uint64(88172645463325252)
	next := func() int {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		if state%4 == 0 {
			return int(state>>8) % 500
		}
		return int(state >> 8 % uint64(len(keys)))
	}
	for range 400_000 {
		c.add(keys[next()])
	}

	b.ReportAllocs()
	for b.Loop() {
		c.add(keys[next()])
	}
}
