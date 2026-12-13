package record

// Column is one column's values over a run of rows, stored as a typed vector instead of a Field
// per row.
//
// The vector for the column's Kind holds one entry per row, so row i is entry i; a null row holds
// a zero entry that must not be read. Like a Record, a Column aliases the decoder's buffers and is
// valid only until the call that received it returns.
type Column struct {
	// Name is the column's name.
	Name string
	// Keys and Values hold a KindMap column's entries: one row each per entry across the whole batch.
	// Row i of the map owns entries EntryOffsets[i] up to EntryOffsets[i+1]. A value that is null in
	// Values has no entry in the map.
	Keys, Values *Column
	// Valid says which rows have a value; nil means every row does.
	Valid []bool
	// Ints holds the rows of a KindInt64 column.
	Ints []int64
	// Floats holds the rows of a KindFloat64 column.
	Floats []float64
	// Bools holds the rows of a KindBool column.
	Bools []bool
	// Data and Offsets hold the rows of a KindBytes column: row i is Data[Offsets[i]:Offsets[i+1]].
	Data    []byte
	Offsets []uint32
	// Indexes, DictData and DictOffsets hold a KindBytes column that is dictionary-encoded, in place
	// of Data and Offsets: row i is dictionary entry Indexes[i], which is
	// DictData[DictOffsets[e]:DictOffsets[e+1]].
	Indexes     []int32
	DictData    []byte
	DictOffsets []uint32
	// EntryOffsets says where each row's entries start in a KindMap column's Keys and Values.
	EntryOffsets []uint32
	// DictID names the dictionary, so a consumer can keep something derived from its entries for as
	// long as the ID is unchanged.
	DictID uint64
	// Kind is the vector this column uses.
	Kind Kind
	// Semantic refines how the values are read, as it does for a Value.
	Semantic Semantic
}

// Dictionary reports whether the column is dictionary-encoded, so its rows are Indexes into the
// dictionary rather than slices of Data.
func (c *Column) Dictionary() bool { return c.Indexes != nil }

// IsNull reports whether row i has no value.
func (c *Column) IsNull(i int) bool {
	return c.Valid != nil && !c.Valid[i]
}

// Entries returns the range of Keys and Values rows that make up row i of a KindMap column.
func (c *Column) Entries(i int) (int, int) {
	return int(c.EntryOffsets[i]), int(c.EntryOffsets[i+1])
}

// MapValue returns row i of a KindMap column as a Map value, built into entries. It allocates only
// when entries has to grow.
func (c *Column) MapValue(i int, entries Record) (Value, Record) {
	entries = entries[:0]
	if c.IsNull(i) {
		return Null(), entries
	}
	lo, hi := c.Entries(i)
	for e := lo; e < hi; e++ {
		if c.Values.IsNull(e) {
			continue
		}
		key := c.Keys.Value(e)
		entries = entries.Append(string(key.Str), c.Values.Value(e))
	}
	return Map(entries), entries
}

// Value returns row i as a Value, referencing the column's buffers without copying them. A KindMap
// column has no Value of its own: use MapValue for it.
func (c *Column) Value(i int) Value {
	if c.IsNull(i) {
		return Null()
	}
	switch c.Kind {
	case KindBool:
		return Bool(c.Bools[i])
	case KindInt64:
		return Int64(c.Ints[i], c.Semantic)
	case KindFloat64:
		if c.Semantic == SemanticFloat32 {
			return Float32(float32(c.Floats[i]))
		}
		return Float64(c.Floats[i])
	case KindBytes:
		if c.Indexes != nil {
			e := c.Indexes[i]
			return Bytes(c.DictData[c.DictOffsets[e]:c.DictOffsets[e+1]])
		}
		return Bytes(c.Data[c.Offsets[i]:c.Offsets[i+1]])
	case KindNull, KindMap, KindList:
	}
	return Null()
}

// Batch is a run of rows stored column by column; every column holds Rows entries.
type Batch struct {
	Columns []Column
	Rows    int
}

// AppendRow appends row i to rec as one field per column, leaving out the columns that are null and
// the maps with no entries. It allocates for each map, so a hot path reads the columns instead.
func (b *Batch) AppendRow(rec Record, i int) Record {
	for c := range b.Columns {
		col := &b.Columns[c]
		if col.IsNull(i) || col.Kind == KindMap {
			continue
		}
		rec = rec.Append(col.Name, col.Value(i))
	}
	// Maps come last, as they do in a decoded record.
	for c := range b.Columns {
		col := &b.Columns[c]
		if col.Kind != KindMap || col.IsNull(i) {
			continue
		}
		if value, _ := col.MapValue(i, nil); len(value.Map) > 0 {
			rec = rec.Append(col.Name, value)
		}
	}
	return rec
}
