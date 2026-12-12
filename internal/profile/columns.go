package profile

import (
	"encoding/binary"
	"errors"

	"github.com/AlexAslan/streamio/internal/formatio"
)

// errMixedColumn reports a column whose batches disagree on whether its values are fixed-width.
var errMixedColumn = errors.New("profile: a column changed between fixed-width and byte values")

// CountRows adds n to the number of records counted.
func (c *Collector) CountRows(n int64) {
	c.records += n
	c.set.records.Add(n)
}

// ConsumeColumn counts one column's values for a run of rows. Counting by the raw value and
// rendering text only when the profile is merged is what makes this cheaper than records.
func (c *Collector) ConsumeColumn(col formatio.Column) error {
	c.path = append(c.path[:0], col.Name...)
	target := c.lookup()
	if target == nil {
		return nil
	}

	fixed := col.Offsets == nil
	if target.render == nil {
		target.render, target.fixed = col.Render, fixed
	} else if target.fixed != fixed {
		return errMixedColumn
	}

	weighted := col.Weights != nil
	var key [8]byte
	var present, empty int64

	if fixed {
		for i, v := range col.Fixed {
			binary.LittleEndian.PutUint64(key[:], v)
			n := int64(1)
			if weighted {
				n = col.Weights[i]
			}
			present += n
			target.counts.addN(key[:], n)
		}
	} else {
		for i := range len(col.Offsets) - 1 {
			value := col.Data[col.Offsets[i]:col.Offsets[i+1]]
			n := int64(1)
			if weighted {
				n = col.Weights[i]
			}
			if len(value) == 0 {
				empty += n
				continue
			}
			present += n
			target.counts.addN(value, n)
		}
	}

	target.nonEmpty += present
	return nil
}

// textCounts returns col's counts keyed by the text they render as, with whether they are
// approximate and their eviction floor. A column fed records already holds text.
func (col *column) textCounts() (*table, bool, int64) {
	if col.render == nil {
		return &col.counts.table, col.counts.approximate(), col.counts.floor()
	}

	// Two raw values can render alike (a float32 widened and a double, say), so their counts are
	// added together.
	text := newTable()
	var scratch []byte
	for e := range col.counts.n {
		scratch = col.render.AppendKey(scratch[:0], col.counts.key(int32(e)))
		h := hashOf(scratch)
		if have, slot := text.find(h, scratch); have >= 0 {
			text.n[have] += col.counts.n[e]
			text.over[have] += col.counts.over[e]
		} else {
			text.insert(slot, h, scratch, col.counts.n[e], col.counts.over[e])
		}
	}
	return &text, col.counts.approximate(), col.counts.floor()
}
