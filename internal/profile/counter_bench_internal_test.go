package profile

import (
	"strconv"
	"testing"
)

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
