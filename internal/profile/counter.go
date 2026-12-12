//nolint:gosec // Entry indexes, slots and key lengths here are bounded by the table's own size.
package profile

import (
	"bytes"
	"cmp"
	"hash/maphash"
	"slices"
)

// hashSeed is shared by every table, so a key hashes the same wherever it is counted.
//
//nolint:gochecknoglobals // A seed is immutable once made, and every table must share it.
var hashSeed = maphash.MakeSeed()

// keySlack rounds a key's storage up, so an evicted key's slot usually fits the next key.
const keySlack = 16

// initialSlots is how many slots a new table starts with, and slotGrowth how much it grows by.
const (
	initialSlots = 16
	slotGrowth   = 2
)

// compactMinArena is the arena size below which wasted key space is not worth reclaiming.
const compactMinArena = 1 << 20

// table counts distinct byte-string keys in flat arrays, with no pointers for the GC to follow.
//
// The keys are open-addressed by hash into slots; an entry is an index into the parallel arrays.
type table struct {
	slots  []int32
	hashes []uint64
	offs   []int
	lens   []uint32
	caps   []uint32
	n      []int64
	over   []int64
	arena  []byte
	waste  int
}

// hashOf is the hash every table uses for key.
func hashOf(key []byte) uint64 { return maphash.Bytes(hashSeed, key) }

func newTable() table {
	return table{slots: slices.Repeat([]int32{-1}, initialSlots)}
}

// size is the number of distinct keys.
func (t *table) size() int { return len(t.n) }

// key returns entry e's key, aliasing the arena: it is valid until the next change to t.
func (t *table) key(e int32) []byte {
	return t.arena[t.offs[e] : t.offs[e]+int(t.lens[e])]
}

// find returns the entry holding key, or -1 and the slot where key would go.
func (t *table) find(h uint64, key []byte) (int32, int) {
	mask := len(t.slots) - 1
	for i := int(h) & mask; ; i = (i + 1) & mask {
		e := t.slots[i]
		if e < 0 {
			return -1, i
		}
		if t.hashes[e] == h && bytes.Equal(t.key(e), key) {
			return e, i
		}
	}
}

// insert adds key as a new entry with count n, at the slot find reported.
func (t *table) insert(slot int, h uint64, key []byte, n, over int64) {
	e := int32(len(t.n))
	capacity := (len(key) + keySlack - 1) / keySlack * keySlack
	t.offs = append(t.offs, len(t.arena))
	t.lens = append(t.lens, uint32(len(key)))
	t.caps = append(t.caps, uint32(capacity))
	t.hashes = append(t.hashes, h)
	t.n = append(t.n, n)
	t.over = append(t.over, over)
	t.arena = append(t.arena, key...)
	t.arena = append(t.arena, make([]byte, capacity-len(key))...)
	t.slots[slot] = e

	if len(t.n)*slotGrowth > len(t.slots) {
		t.grow()
	}
}

// grow doubles the slot array and places every entry again.
func (t *table) grow() {
	t.slots = slices.Repeat([]int32{-1}, len(t.slots)*slotGrowth)
	mask := len(t.slots) - 1
	for e, h := range t.hashes {
		i := int(h) & mask
		for t.slots[i] >= 0 {
			i = (i + 1) & mask
		}
		t.slots[i] = int32(e)
	}
}

// unlink empties the slot holding entry e, shifting later entries back so lookups still find them.
func (t *table) unlink(e int32) {
	mask := len(t.slots) - 1
	i := int(t.hashes[e]) & mask
	for t.slots[i] != e {
		i = (i + 1) & mask
	}

	for j := i; ; {
		j = (j + 1) & mask
		next := t.slots[j]
		if next < 0 {
			break
		}
		ideal := int(t.hashes[next]) & mask
		// next may move into the gap unless its ideal slot lies cyclically in (i, j].
		if (j > i && (ideal <= i || ideal > j)) || (j < i && ideal <= i && ideal > j) {
			t.slots[i] = next
			i = j
		}
	}
	t.slots[i] = -1
}

// rekey gives entry e a new key, which must already be unlinked from its old position.
func (t *table) rekey(e int32, h uint64, key []byte) {
	t.hashes[e] = h
	if len(key) <= int(t.caps[e]) {
		copy(t.arena[t.offs[e]:], key)
		t.lens[e] = uint32(len(key))
		return
	}

	t.waste += int(t.caps[e])
	capacity := (len(key) + keySlack - 1) / keySlack * keySlack
	t.offs[e] = len(t.arena)
	t.lens[e] = uint32(len(key))
	t.caps[e] = uint32(capacity)
	t.arena = append(t.arena, key...)
	t.arena = append(t.arena, make([]byte, capacity-len(key))...)

	if t.waste > compactMinArena && t.waste > len(t.arena)/2 {
		t.compact()
	}
}

// compact rewrites the arena without the space abandoned by keys that outgrew their slot.
func (t *table) compact() {
	live := make([]byte, 0, len(t.arena)-t.waste)
	for e := range t.offs {
		start := len(live)
		live = append(live, t.arena[t.offs[e]:t.offs[e]+int(t.caps[e])]...)
		t.offs[e] = start
	}
	t.arena = live
	t.waste = 0
}

// link puts entry e, already holding its key, into the slot find reported for that key.
func (t *table) link(e int32, h uint64, key []byte) {
	_, slot := t.find(h, key)
	t.slots[slot] = e
}

// counter counts keys exactly until it holds limit distinct ones, then switches to Space-Saving:
// the least-counted key is evicted for each newcomer, which inherits that count, so frequent keys
// always survive and no count is ever under-reported.
type counter struct {
	// ranks orders the entries by count once the counter turns approximate; nil while it is exact.
	ranks *ranks
	table
	limit int
}

// ranks is a stream summary: entries with the same count share a bucket, and the buckets are kept
// in count order. Evicting the least-counted entry and raising an entry's count by one are both
// constant time, where a heap spends a logarithmic number of moves on each.
type ranks struct {
	// Per entry: its bucket and its neighbours in that bucket (-1 for none).
	bucket, next, prev []int32
	// Per bucket: its count, its first entry, its neighbours in count order, and a free list.
	count    []int64
	head     []int32
	up, down []int32
	free     []int32
	lowest   int32
}

func newCounter(limit int) counter {
	return counter{table: newTable(), limit: limit}
}

// approximate reports whether the counter has started evicting.
func (c *counter) approximate() bool { return c.ranks != nil }

// floor is the most a key this counter no longer tracks could have been seen: the count of its
// least-counted key, or zero while it is still exact.
func (c *counter) floor() int64 {
	if c.ranks == nil {
		return 0
	}
	return c.ranks.count[c.ranks.lowest]
}

// add counts one sighting of key.
func (c *counter) add(key []byte) {
	c.addN(key, 1)
}

// addN counts n sightings of key at once.
func (c *counter) addN(key []byte, n int64) {
	h := hashOf(key)
	e, slot := c.find(h, key)
	if e >= 0 {
		c.n[e] += n
		if c.ranks != nil {
			c.ranks.raise(e, c.n[e])
		}
		return
	}

	if c.ranks == nil {
		if c.size() < c.limit {
			c.insert(slot, h, key, n, 0)
			return
		}
		c.startRanks()
	}

	victim := c.ranks.head[c.ranks.lowest]
	c.unlink(victim)
	c.over[victim] = c.n[victim]
	c.n[victim] += n
	c.rekey(victim, h, key)
	c.link(victim, h, key)
	c.ranks.raise(victim, c.n[victim])
}

// startRanks groups every entry by count so the least-counted one can be evicted.
func (c *counter) startRanks() {
	order := make([]int32, c.size())
	for e := range order {
		order[e] = int32(e)
	}
	slices.SortFunc(order, func(a, b int32) int { return cmp.Compare(c.n[a], c.n[b]) })

	r := &ranks{
		bucket: make([]int32, c.size()),
		next:   make([]int32, c.size()),
		prev:   make([]int32, c.size()),
		lowest: -1,
	}
	last := int32(-1)
	for _, e := range order {
		if last < 0 || r.count[last] != c.n[e] {
			last = r.newBucket(c.n[e], last)
		}
		r.push(last, e)
	}
	c.ranks = r
}

// newBucket adds an empty bucket holding count above the bucket below, which is -1 for the lowest.
func (r *ranks) newBucket(count int64, below int32) int32 {
	var b int32
	if n := len(r.free); n > 0 {
		b, r.free = r.free[n-1], r.free[:n-1]
		r.count[b], r.head[b] = count, -1
	} else {
		b = int32(len(r.count))
		r.count = append(r.count, count)
		r.head = append(r.head, -1)
		r.up = append(r.up, -1)
		r.down = append(r.down, -1)
	}

	r.down[b] = below
	if below < 0 {
		r.up[b] = r.lowest
		r.lowest = b
	} else {
		r.up[b] = r.up[below]
		r.up[below] = b
	}
	if above := r.up[b]; above >= 0 {
		r.down[above] = b
	}
	return b
}

// push puts entry e at the front of bucket b.
func (r *ranks) push(b, e int32) {
	r.bucket[e] = b
	r.prev[e] = -1
	r.next[e] = r.head[b]
	if first := r.head[b]; first >= 0 {
		r.prev[first] = e
	}
	r.head[b] = e
}

// remove takes entry e out of its bucket, and drops the bucket if that leaves it empty. It returns
// the bucket e was in, or the one just below it if that bucket was dropped.
func (r *ranks) remove(e int32) int32 {
	b := r.bucket[e]
	if prev := r.prev[e]; prev >= 0 {
		r.next[prev] = r.next[e]
	} else {
		r.head[b] = r.next[e]
	}
	if next := r.next[e]; next >= 0 {
		r.prev[next] = r.prev[e]
	}
	if r.head[b] >= 0 {
		return b
	}

	below, above := r.down[b], r.up[b]
	if below >= 0 {
		r.up[below] = above
	} else {
		r.lowest = above
	}
	if above >= 0 {
		r.down[above] = below
	}
	r.free = append(r.free, b)
	return below
}

// raise moves entry e to the bucket for count, which is above its current one.
func (r *ranks) raise(e int32, count int64) {
	b := r.bucket[e]

	// An entry alone in its bucket, with no bucket at its new count in the way, stays put and the
	// bucket's count changes.
	if r.next[e] < 0 && r.prev[e] < 0 {
		if above := r.up[b]; above < 0 || r.count[above] > count {
			r.count[b] = count
			return
		}
	}

	below := r.remove(e)
	// Walk up to where count belongs, starting from where e was.
	var above int32
	if below >= 0 {
		above = r.up[below]
	} else {
		above = r.lowest
	}
	for above >= 0 && r.count[above] < count {
		below, above = above, r.up[above]
	}

	if above >= 0 && r.count[above] == count {
		r.push(above, e)
		return
	}
	r.push(r.newBucket(count, below), e)
}
