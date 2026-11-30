package jsonio

import "github.com/AlexAslan/streamio/record"

// slabBlockLen is the minimum element count of a slab block.
const slabBlockLen = 128

// slab hands out slices that stay valid until reset, carved from reusable blocks so a steady
// stream of batches stops allocating once the blocks have grown to fit one.
type slab[T any] struct {
	blocks [][]T
	cur    int
}

// copyOf returns a slice holding a copy of vals, valid until the next reset.
func (s *slab[T]) copyOf(vals []T) []T {
	n := len(vals)
	for ; s.cur < len(s.blocks); s.cur++ {
		block := s.blocks[s.cur]
		if cap(block)-len(block) >= n {
			return s.take(vals)
		}
	}

	s.blocks = append(s.blocks, make([]T, 0, max(slabBlockLen, n)))
	return s.take(vals)
}

// take appends vals to the current block and returns the part it added.
func (s *slab[T]) take(vals []T) []T {
	s.blocks[s.cur] = append(s.blocks[s.cur], vals...)
	block := s.blocks[s.cur]
	return block[len(block)-len(vals) : len(block) : len(block)]
}

// reset makes every block's memory available again. Stale elements are left in place: they are
// overwritten as the blocks refill, and they only reference memory the decoder reuses anyway.
func (s *slab[T]) reset() {
	for i := range s.blocks {
		s.blocks[i] = s.blocks[i][:0]
	}
	s.cur = 0
}

// nestScratch holds a decoder's nested-value memory for one batch: work stacks that collect an
// object's fields or an array's elements while they are still being read, and slabs that keep the
// finished slices alive until the batch ends.
type nestScratch struct {
	fieldStack []record.Field
	valueStack []record.Value
	fields     slab[record.Field]
	values     slab[record.Value]
}

// reset ends the batch the scratch's slices belonged to.
func (n *nestScratch) reset() {
	n.fields.reset()
	n.values.reset()
}
