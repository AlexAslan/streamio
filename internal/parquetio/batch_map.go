package parquetio

import (
	"fmt"
	"io"

	parquetgo "github.com/parquet-go/parquet-go"

	"github.com/AlexAslan/streamio/internal/formatio"
	"github.com/AlexAslan/streamio/record"
)

// optionalMapDef is a map key leaf's definition level when the map itself can be null: one for the map, one for the
// repeated group its entries are in.
const optionalMapDef = 2

// mapRows is what reading one leaf of a map column says about the rows: where each row's entries
// start, and which rows have a map at all.
type mapRows struct {
	offs    []uint32
	present []bool
	hasNull bool
}

func (m *mapRows) reset() {
	m.offs, m.present, m.hasNull = append(m.offs[:0], 0), m.present[:0], false
}

// mapPlan is one map column: the leaves holding its keys and its values.
type mapPlan struct {
	keyLeaf, valueLeaf int
	// entryDef is the definition level at which an entry exists, so a smaller one marks a row whose
	// map is null or empty.
	entryDef int
	// optional says the map itself can be null, which a definition level of zero then marks.
	optional bool
}

// mapState is a map column's buffers for the batch being read.
type mapState struct {
	rows, scratch mapRows
	keys, values  record.Column
}

// planMap checks that the leaves of one map column are strings under a single repeated group, which is
// all the column path reads; anything else, such as a map of structs, is read as records.
func (s *sharedState) planMap(keyLeaf, valueLeaf int) (mapPlan, error) {
	k, v := s.columnMeta[keyLeaf], s.columnMeta[valueLeaf]
	ok := k.maxRep == 1 && v.maxRep == 1 && !k.optional &&
		(k.maxDef == 1 || k.maxDef == optionalMapDef) && (v.maxDef == k.maxDef || v.maxDef == k.maxDef+1) &&
		isBytes(k) && isBytes(v)
	if !ok {
		return mapPlan{}, formatio.ErrNotColumnar
	}
	return mapPlan{keyLeaf: keyLeaf, valueLeaf: valueLeaf, entryDef: k.maxDef, optional: k.maxDef == optionalMapDef}, nil
}

func isBytes(m columnMeta) bool {
	return m.kind == parquetgo.ByteArray
}

// mapRead is the progress of one readMapRows call.
type mapRead struct {
	v       *vector
	rows    *mapRows
	plan    mapPlan
	n       int
	begun   int
	entries uint32
}

// readMapRows reads the next n rows of one leaf of a map column. It appends to v a value for every
// entry (a null where an entry has no value) and to rows where each row's entries end.
func (c *pageCursor) readMapRows(n int, v *vector, rows *mapRows, plan mapPlan) error {
	st := &mapRead{v: v, rows: rows, plan: plan, n: n}
	for {
		if c.left == 0 {
			ok, err := c.load()
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			continue
		}

		for c.left > 0 {
			done, err := c.mapSlot(st)
			if err != nil {
				return err
			}
			if done {
				return nil
			}
		}
	}

	if st.begun < n {
		return fmt.Errorf("%w: chunk ended %d rows short", io.ErrUnexpectedEOF, n-st.begun)
	}
	rows.offs = append(rows.offs, st.entries)
	return nil
}

// mapSlot reads the page's next slot: the start of a row, an entry, or a placeholder for a null or
// empty map. It reports true, leaving the slot unread, when it is the start of a row past the n wanted.
func (c *pageCursor) mapSlot(st *mapRead) (bool, error) {
	rep, def := c.reps[c.rowOfPage], int(c.defs[c.rowOfPage])
	if rep == 0 {
		if st.begun == st.n {
			st.rows.offs = append(st.rows.offs, st.entries)
			return true, nil
		}
		if st.begun > 0 {
			st.rows.offs = append(st.rows.offs, st.entries)
		}
		st.begun++
		st.rows.begin(!st.plan.optional || def > 0)
	}
	c.rowOfPage++
	c.left--

	if def < st.plan.entryDef {
		return false, nil
	}
	st.entries++
	return false, c.appendEntry(st.v, def)
}

// begin notes the start of a row, whose map is there or null.
func (m *mapRows) begin(present bool) {
	m.present = append(m.present, present)
	m.hasNull = m.hasNull || !present
}

// appendEntry adds the entry at the cursor to v: its value if def says it has one, else a null.
func (c *pageCursor) appendEntry(v *vector, def int) error {
	valid := def == c.meta.maxDef
	v.valid = append(v.valid, valid)
	if !valid {
		v.hasNull = true
		c.appendNull(v)
		return nil
	}
	if err := c.appendValue(v); err != nil {
		return err
	}
	c.next++
	return nil
}
