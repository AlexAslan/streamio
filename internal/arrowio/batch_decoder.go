package arrowio

import (
	"context"
	"fmt"
	"io"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"github.com/AlexAslan/streamio/internal/formatio"
	"github.com/AlexAslan/streamio/internal/options"
	"github.com/AlexAslan/streamio/record"
)

// defaultBatchRows is how many rows a batch holds when the configuration does not say.
const defaultBatchRows = 1000

// scratch holds the buffers one column's vectors are built in, reused batch after batch.
type scratch struct {
	kids         []scratch
	cols         []record.Column
	entryOffsets []uint32
	valid        []bool
	ints         []int64
	floats       []float64
	bools        []bool
	data         []byte
	offs         []uint32
	child        record.Column
}

// batchDecoder reads record batches as row-aligned column vectors, cutting each into batches of at
// most the configured size. It implements formatio.SplittableBatchDecoder.
type batchDecoder struct {
	s       *sharedState
	columns []columnMeta
	buf     []scratch
	maps    []mapScratch
}

// mapScratch holds the buffers one map column's entries are built in.
type mapScratch struct {
	keys         scratch
	values       scratch
	entryOffsets []uint32
	valid        []bool
	keyCol       record.Column
	valueCol     record.Column
}

// NewBatchDecoder opens src for reading as column batches. It returns formatio.ErrNotColumnar for a
// file with list or struct columns, maps of anything but strings, or other unsupported columns,
// which have to be read as records.
//
//nolint:ireturn // formatio.BatchDecoder is the constructor type streamio's format registry stores.
func NewBatchDecoder(cfg options.Config, src options.Source) (formatio.BatchDecoder, error) {
	s, err := openShared(cfg, src)
	if err != nil {
		return nil, err
	}

	columns := make([]columnMeta, 0, len(s.schema.Fields()))
	for i, f := range s.schema.Fields() {
		if !options.ColumnSelected(cfg.Run.Columns, f.Name) {
			continue
		}
		kind, semantic, classifyErr := classify(f.Type)
		if classifyErr != nil || !columnar(f.Type) {
			return nil, formatio.ErrNotColumnar
		}
		columns = append(columns, columnMeta{name: f.Name, dataType: f.Type, kind: kind, semantic: semantic, index: i})
	}
	return newBatchDecoderFor(s, columns), nil
}

func newBatchDecoderFor(s *sharedState, columns []columnMeta) *batchDecoder {
	return &batchDecoder{
		s: s, columns: columns, buf: make([]scratch, len(columns)), maps: make([]mapScratch, len(columns)),
	}
}

// columnar reports whether the column path can read a top-level column of type dt: a flat column, a
// map of strings, or a list or struct whose elements and fields are, in turn, flat or lists or structs.
func columnar(dt arrow.DataType) bool {
	if _, isMap := dt.(*arrow.MapType); isMap {
		return isStringMap(dt)
	}
	return nested(dt)
}

// nested reports whether dt is a flat type, or a list or struct made only of such types and of lists
// and structs. A map inside a list or struct is not read column by column.
func nested(dt arrow.DataType) bool {
	switch t := dt.(type) {
	case *arrow.ListType:
		return nested(t.Elem())
	case *arrow.StructType:
		for _, f := range t.Fields() {
			if !nested(f.Type) {
				return false
			}
		}
		return true
	case *arrow.MapType:
		return false
	default:
		_, _, err := classify(dt)
		return err == nil
	}
}

// isStringMap reports whether dt is a map whose keys and values are strings, which is all the column
// path reads.
func isStringMap(dt arrow.DataType) bool {
	mt, ok := dt.(*arrow.MapType)
	if !ok {
		return false
	}
	isString := func(t arrow.DataType) bool {
		kind, _, err := classify(t)
		return err == nil && kind == record.KindBytes
	}
	return isString(mt.KeyType()) && isString(mt.ItemType())
}

// Split returns up to limit decoders over the same file, this one first, capped at the record-batch
// count since a record batch is the smallest unit claimed.
func (d *batchDecoder) Split(limit int) []formatio.BatchDecoder {
	n := max(min(limit, d.s.numRecords), 1)

	decoders := make([]formatio.BatchDecoder, 0, n)
	decoders = append(decoders, d)
	for range n - 1 {
		decoders = append(decoders, newBatchDecoderFor(d.s, d.columns))
	}
	return decoders
}

// Close does nothing: the decoder holds no batch between units.
func (d *batchDecoder) Close() error { return nil }

// NextUnit claims the next unread record batch and passes its rows to fn in batches.
func (d *batchDecoder) NextUnit(ctx context.Context, fn func(record.Batch) error) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	idx := d.s.nextBatch.Add(1) - 1
	if idx >= int64(d.s.numRecords) {
		return 0, io.EOF
	}

	rb, err := d.s.reader.RecordBatchAt(int(idx))
	if err != nil {
		return 0, fmt.Errorf("arrow: record batch %d: %w", idx, err)
	}
	defer rb.Release()

	size := d.s.batchSize
	if size <= 0 {
		size = defaultBatchRows
	}
	total := int(rb.NumRows())
	out := record.Batch{Columns: make([]record.Column, len(d.columns))}
	for lo := 0; lo < total; lo += size {
		if err = ctx.Err(); err != nil {
			return 0, err
		}
		hi := min(lo+size, total)
		if err = d.emit(rb, lo, hi, &out, fn); err != nil {
			return 0, err
		}
	}
	return int64(total), nil
}

// emit builds rows lo to hi of rb as a batch and passes it to fn.
func (d *batchDecoder) emit(
	rb arrow.RecordBatch, lo, hi int, out *record.Batch, fn func(record.Batch) error,
) error {
	slice := rb.NewSlice(int64(lo), int64(hi))
	defer slice.Release()

	for i, meta := range d.columns {
		var col record.Column
		var err error
		if _, isMap := meta.dataType.(*arrow.MapType); isMap {
			col, err = d.mapColumn(&d.maps[i], slice.Column(meta.index), meta)
		} else {
			col, err = d.column(&d.buf[i], slice.Column(meta.index), meta)
		}
		if err != nil {
			return fmt.Errorf("field %q: %w", meta.name, err)
		}
		out.Columns[i] = col
	}
	out.Rows = hi - lo
	return fn(*out)
}

// mapColumn builds a map column from arr, whose entries sit side by side in its key and item arrays.
func (d *batchDecoder) mapColumn(m *mapScratch, arr arrow.Array, meta columnMeta) (record.Column, error) {
	a, ok := arr.(*array.Map)
	if !ok {
		return record.Column{}, fmt.Errorf("%w: %T", errUnsupportedArrowType, arr)
	}
	mt, ok := meta.dataType.(*arrow.MapType)
	if !ok {
		return record.Column{}, fmt.Errorf("%w: %s", errUnsupportedArrowType, meta.dataType)
	}

	// The array's offsets point into its whole key and item arrays, so cut those down to this row range.
	// ValueOffsets is used because Offsets ignores where a sliced array starts.
	m.entryOffsets = append(m.entryOffsets[:0], 0)
	first, last := 0, 0
	for i := range a.Len() {
		lo, hi := a.ValueOffsets(i)
		if i == 0 {
			first = int(lo)
		}
		last = int(hi)
		m.entryOffsets = append(m.entryOffsets, uint32(last-first)) //nolint:gosec // Bounded by a batch's size.
	}

	keys := array.NewSlice(a.Keys(), int64(first), int64(last))
	defer keys.Release()
	items := array.NewSlice(a.Items(), int64(first), int64(last))
	defer items.Release()

	var err error
	m.keyCol, err = d.column(&m.keys, keys, columnMeta{name: "key", dataType: mt.KeyType(), kind: record.KindBytes})
	if err != nil {
		return record.Column{}, err
	}
	m.valueCol, err = d.column(
		&m.values, items, columnMeta{name: "value", dataType: mt.ItemType(), kind: record.KindBytes},
	)
	if err != nil {
		return record.Column{}, err
	}

	col := record.Column{
		Name: meta.name, Kind: record.KindMap, EntryOffsets: m.entryOffsets, Keys: &m.keyCol, Values: &m.valueCol,
	}
	if a.NullN() > 0 {
		m.valid = m.valid[:0]
		for i := range a.Len() {
			m.valid = append(m.valid, a.IsValid(i))
		}
		col.Valid = m.valid
	}
	return col, nil
}

// listColumn fills col, a list column, from a: its elements sit side by side in the array's values, cut
// down to the rows being built. ValueOffsets is used because Offsets ignores where a slice starts.
func (d *batchDecoder) listColumn(b *scratch, a *array.List, col record.Column) (record.Column, error) {
	lt, ok := a.DataType().(*arrow.ListType)
	if !ok {
		return col, fmt.Errorf("%w: %s", errUnsupportedArrowType, a.DataType())
	}
	elemKind, elemSemantic, err := classify(lt.Elem())
	if err != nil {
		return col, err
	}

	b.entryOffsets = append(b.entryOffsets[:0], 0)
	first, last := 0, 0
	for i := range a.Len() {
		lo, hi := a.ValueOffsets(i)
		if i == 0 {
			first = int(lo)
		}
		last = int(hi)
		b.entryOffsets = append(b.entryOffsets, uint32(last-first)) //nolint:gosec // Bounded by a batch's size.
	}

	elems := array.NewSlice(a.ListValues(), int64(first), int64(last))
	defer elems.Release()
	if len(b.kids) < 1 {
		b.kids = make([]scratch, 1)
	}
	b.child, err = d.column(&b.kids[0], elems, columnMeta{
		name: "element", dataType: lt.Elem(), kind: elemKind, semantic: elemSemantic,
	})
	if err != nil {
		return col, err
	}
	col.Values, col.EntryOffsets = &b.child, b.entryOffsets
	return col, nil
}

// structColumn fills col, a struct column, from a: one column per field, each with a row per row of the
// struct.
func (d *batchDecoder) structColumn(b *scratch, a *array.Struct, col record.Column) (record.Column, error) {
	st, ok := a.DataType().(*arrow.StructType)
	if !ok {
		return col, fmt.Errorf("%w: %s", errUnsupportedArrowType, a.DataType())
	}

	n := st.NumFields()
	if len(b.kids) < n {
		b.kids = make([]scratch, n)
	}
	b.cols = b.cols[:0]
	for f := range n {
		field := st.Field(f)
		kind, semantic, err := classify(field.Type)
		if err != nil {
			return col, fmt.Errorf("field %q: %w", field.Name, err)
		}
		child, err := d.column(&b.kids[f], a.Field(f), columnMeta{
			name: field.Name, dataType: field.Type, kind: kind, semantic: semantic,
		})
		if err != nil {
			return col, fmt.Errorf("field %q: %w", field.Name, err)
		}
		b.cols = append(b.cols, child)
	}
	col.Children = b.cols
	return col, nil
}

// column builds one column's vector from arr.
func (d *batchDecoder) column(b *scratch, arr arrow.Array, meta columnMeta) (record.Column, error) {
	col := record.Column{Name: meta.name, Kind: meta.kind, Semantic: meta.semantic}
	if arr.NullN() > 0 {
		b.valid = b.valid[:0]
		for i := range arr.Len() {
			b.valid = append(b.valid, arr.IsValid(i))
		}
		col.Valid = b.valid
	}

	switch a := arr.(type) {
	case *array.List:
		return d.listColumn(b, a, col)
	case *array.Struct:
		return d.structColumn(b, a, col)
	default:
		return scalarColumn(b, arr, col)
	}
}

// scalarColumn fills col, a flat column, from arr.
func scalarColumn(b *scratch, arr arrow.Array, col record.Column) (record.Column, error) {
	switch a := arr.(type) {
	case *array.Boolean:
		b.bools = b.bools[:0]
		for i := range a.Len() {
			b.bools = append(b.bools, a.Value(i))
		}
		col.Bools = b.bools
	case *array.Int8:
		col.Ints = widen(b, a.Int8Values())
	case *array.Int16:
		col.Ints = widen(b, a.Int16Values())
	case *array.Int32:
		col.Ints = widen(b, a.Int32Values())
	case *array.Int64:
		col.Ints = a.Int64Values()
	case *array.Uint8:
		col.Ints = widen(b, a.Uint8Values())
	case *array.Uint16:
		col.Ints = widen(b, a.Uint16Values())
	case *array.Uint32:
		col.Ints = widen(b, a.Uint32Values())
	case *array.Uint64:
		col.Ints = widen(b, a.Uint64Values())
	case *array.Date32:
		col.Ints = widen(b, a.Date32Values())
	case *array.Timestamp:
		col.Ints = widen(b, a.TimestampValues())
	case *array.Date64:
		b.ints = b.ints[:0]
		for _, v := range a.Date64Values() {
			b.ints = append(b.ints, int64(v)/millisPerDay)
		}
		col.Ints = b.ints
	case *array.Float32:
		b.floats = b.floats[:0]
		for _, v := range a.Float32Values() {
			b.floats = append(b.floats, float64(v))
		}
		col.Floats = b.floats
	case *array.Float64:
		col.Floats = a.Float64Values()
	default:
		if col.Kind != record.KindBytes {
			return col, fmt.Errorf("%w: %T", errUnsupportedArrowType, arr)
		}
		col.Data, col.Offsets = bytesOf(b, arr)
	}
	return col, nil
}

// widen copies values into the scratch ints as 64-bit integers, keeping unsigned values' bits.
func widen[T integer](b *scratch, values []T) []int64 {
	b.ints = b.ints[:0]
	for _, v := range values {
		b.ints = append(b.ints, int64(v))
	}
	return b.ints
}

// bytesOf returns arr's strings as one buffer and a row-aligned offset per row, using the array's
// own bytes when its offsets fit in 32 bits and copying otherwise.
func bytesOf(b *scratch, arr arrow.Array) ([]byte, []uint32) {
	var ok bool
	var data []byte
	b.offs = b.offs[:0]
	switch a := arr.(type) {
	case *array.String:
		b.offs, ok = rebase(b.offs, a.ValueOffsets())
		data = a.ValueBytes()
	case *array.Binary:
		b.offs, ok = rebase(b.offs, a.ValueOffsets())
		data = a.ValueBytes()
	case *array.LargeString:
		b.offs, ok = rebase(b.offs, a.ValueOffsets())
		data = a.ValueBytes()
	case *array.LargeBinary:
		b.offs, ok = rebase(b.offs, a.ValueOffsets())
		data = a.ValueBytes()
	}
	if ok {
		return data, b.offs
	}

	b.data, b.offs = b.data[:0], append(b.offs[:0], 0)
	for i := range arr.Len() {
		if arr.IsValid(i) {
			b.data = appendBytesAt(b.data, arr, i)
		}
		b.offs = append(b.offs, uint32(len(b.data))) //nolint:gosec // Bounded by a batch's size.
	}
	return b.data, b.offs
}
