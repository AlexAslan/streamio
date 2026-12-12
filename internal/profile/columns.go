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

	var present int64
	if fixed {
		present = countFixed(&target.counts, col)
	} else {
		present = countBytes(&target.counts, col)
	}
	target.nonEmpty += present
	return nil
}

// weightAt is how many times key i was seen: one, unless the column carries weights.
func weightAt(col formatio.Column, i int) int64 {
	if col.Weights == nil {
		return 1
	}
	return col.Weights[i]
}

// countFixed counts a column of fixed-width values and returns how many were present. A weight of
// zero or less means the key was not seen, and counting it would break the counter's ordering.
func countFixed(counts *counter, col formatio.Column) int64 {
	var key [8]byte
	var present int64
	for i, v := range col.Fixed {
		n := weightAt(col, i)
		if n <= 0 {
			continue
		}
		binary.LittleEndian.PutUint64(key[:], v)
		present += n
		counts.addN(key[:], n)
	}
	return present
}

// countBytes counts a column of byte strings and returns how many non-empty ones were present.
func countBytes(counts *counter, col formatio.Column) int64 {
	var present int64
	for i := range len(col.Offsets) - 1 {
		value := col.Data[col.Offsets[i]:col.Offsets[i+1]]
		n := weightAt(col, i)
		if len(value) == 0 || n <= 0 {
			continue
		}
		present += n
		counts.addN(value, n)
	}
	return present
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
