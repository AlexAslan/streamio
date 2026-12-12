package profile

import (
	"bytes"
	"hash/maphash"
	"slices"
)

// hashSeed is shared by every table, so a key hashes the same wherever it is counted.
//
//nolint:gochecknoglobals // A seed is immutable once made, and every table must share it.
var hashSeed = maphash.MakeSeed()

// keySlack rounds a key's storage up, so an evicted key's slot usually fits the next key.
const keySlack = 16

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
	return table{slots: slices.Repeat([]int32{-1}, 16)}
}

// size is the number of distinct keys.
func (t *table) size() int { return len(t.n) }

// key returns entry e's key, aliasing the arena: it is valid until the next change to t.
func (t *table) key(e int32) []byte {
	return t.arena[t.offs[e] : t.offs[e]+int(t.lens[e])]
}

// find returns the entry holding key, or -1 and the slot where key would go.
func (t *table) find(h uint64, key []byte) (entry int32, slot int) {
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

// insert adds key as a new entry with count n, at the slot find reported. It returns the entry.
func (t *table) insert(slot int, h uint64, key []byte, n, over int64) int32 {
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

	if len(t.n)*2 > len(t.slots) {
		t.grow()
	}
	return e
}

// grow doubles the slot array and places every entry again.
func (t *table) grow() {
	t.slots = slices.Repeat([]int32{-1}, len(t.slots)*2)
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
	table
	limit int
	// heap is a min-heap of entries by count, built when the counter turns approximate, and pos is
	// each entry's place in it.
	heap []int32
	pos  []int32
}

func newCounter(limit int) counter {
	return counter{table: newTable(), limit: limit}
}

// approximate reports whether the counter has started evicting.
func (c *counter) approximate() bool { return c.heap != nil }

// floor is the most a key this counter no longer tracks could have been seen: the count of its
// least-counted key, or zero while it is still exact.
func (c *counter) floor() int64 {
	if c.heap == nil {
		return 0
	}
	return c.n[c.heap[0]]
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
		if c.heap != nil {
			c.siftDown(int(c.pos[e]))
		}
		return
	}

	if c.heap == nil {
		if c.size() < c.limit {
			c.insert(slot, h, key, n, 0)
			return
		}
		c.startHeap()
	}

	victim := c.heap[0]
	c.unlink(victim)
	c.over[victim] = c.n[victim]
	c.n[victim] += n
	c.rekey(victim, h, key)
	c.link(victim, h, key)
	c.siftDown(0)
}

// startHeap orders every entry by count so the least-counted one can be evicted.
func (c *counter) startHeap() {
	c.heap = make([]int32, c.size())
	c.pos = make([]int32, c.size())
	for e := range c.heap {
		c.heap[e] = int32(e)
		c.pos[e] = int32(e)
	}
	for i := len(c.heap)/heapArity - 1; i >= 0; i-- {
		c.siftDown(i)
	}
}

// siftDown restores the min-heap property below position i, keeping pos current.
func (c *counter) siftDown(i int) {
	h := c.heap
	for {
		smallest := i
		if l := heapArity*i + 1; l < len(h) && c.n[h[l]] < c.n[h[smallest]] {
			smallest = l
		}
		if r := heapArity*i + heapArity; r < len(h) && c.n[h[r]] < c.n[h[smallest]] {
			smallest = r
		}
		if smallest == i {
			c.pos[h[i]] = int32(i)
			return
		}
		h[i], h[smallest] = h[smallest], h[i]
		c.pos[h[i]] = int32(i)
		i = smallest
	}
}
