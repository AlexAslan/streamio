package parquetio

import (
	"context"
	"errors"
	"fmt"
	"io"

	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/encoding"
	"github.com/parquet-go/parquet-go/format"

	"github.com/AlexAslan/streamio/internal/formatio"
	"github.com/AlexAslan/streamio/internal/options"
	"github.com/AlexAslan/streamio/record"
)

// defaultBatchRows is how many rows a batch holds when the configuration does not say.
const defaultBatchRows = 1000

// bitsPerByte is how many booleans a packed byte holds.
const bitsPerByte = 8

// errCorruptIndex reports a dictionary index outside its dictionary.
var errCorruptIndex = errors.New("parquet: dictionary index out of range")

// vector is one column of the row group being read, with a value (or a placeholder) per row.
type vector struct {
	valid  []bool
	ints   []int64
	floats []float64
	bools  []bool
	data   []byte
	offs   []uint32
	// hasNull says some row has no value, so valid is worth passing on.
	hasNull bool
}

// batchDecoder reads row groups column by column into row-aligned vectors and hands them on in
// batches of rows. It implements formatio.SplittableBatchDecoder.
type batchDecoder struct {
	s    *sharedState
	cols []record.Column
	vecs []vector
}

// NewBatchDecoder opens src for reading as column batches. It returns formatio.ErrNotColumnar for a
// file with nested, repeated or unsupported columns, which have to be read as records.
//
//nolint:ireturn // formatio.BatchDecoder is the constructor type streamio's format registry stores.
func NewBatchDecoder(cfg options.Config, src options.Source) (formatio.BatchDecoder, error) {
	s, err := openShared(cfg, src)
	if err != nil {
		return nil, err
	}
	return s.newBatchDecoder()
}

func (s *sharedState) newBatchDecoder() (*batchDecoder, error) {
	if len(s.mapOrder) > 0 {
		return nil, formatio.ErrNotColumnar
	}

	cols := make([]record.Column, len(s.leafPaths))
	for i, path := range s.leafPaths {
		meta := s.columnMeta[i]
		if len(path) != 1 || meta.repeated || s.chunkIndex[i] < 0 {
			return nil, formatio.ErrNotColumnar
		}
		col := record.Column{Name: path[0], Semantic: semanticOf(meta.logicalType)}
		switch meta.kind { //nolint:exhaustive // Int96 and the rest are read as records.
		case parquetgo.Boolean:
			col.Kind = record.KindBool
		case parquetgo.Int32, parquetgo.Int64:
			col.Kind = record.KindInt64
		case parquetgo.Float:
			col.Kind, col.Semantic = record.KindFloat64, record.SemanticFloat32
		case parquetgo.Double:
			col.Kind = record.KindFloat64
		case parquetgo.ByteArray, parquetgo.FixedLenByteArray:
			col.Kind = record.KindBytes
		default:
			return nil, formatio.ErrNotColumnar
		}
		cols[i] = col
	}
	return &batchDecoder{s: s, cols: cols, vecs: make([]vector, len(cols))}, nil
}

// semanticOf is the semantic a column's logical type gives its integers; the others have none.
func semanticOf(lt *format.LogicalType) record.Semantic {
	if lt == nil {
		return record.SemanticNone
	}
	switch t := lt.Value.(type) {
	case *format.DateType:
		return record.SemanticDate
	case *format.TimestampType:
		return timestampSemantic(t.Unit)
	case *format.IntType:
		if !t.IsSigned {
			return record.SemanticUnsigned
		}
	}
	return record.SemanticNone
}

// Split returns up to limit decoders over the same file, this one first, capped at the row-group
// count since a row group is the smallest unit claimed.
func (d *batchDecoder) Split(limit int) []formatio.BatchDecoder {
	n := max(min(limit, len(d.s.rowGroups)), 1)

	decoders := make([]formatio.BatchDecoder, 0, n)
	decoders = append(decoders, d)
	for range n - 1 {
		decoders = append(decoders, &batchDecoder{
			s: d.s, cols: append([]record.Column(nil), d.cols...), vecs: make([]vector, len(d.cols)),
		})
	}
	return decoders
}

// Close does nothing: the decoder holds no reader between units.
func (d *batchDecoder) Close() error { return nil }

// NextUnit reads the next unclaimed row group and passes its rows to fn in batches.
func (d *batchDecoder) NextUnit(ctx context.Context, fn func(record.Batch) error) (int64, error) {
	idx := d.s.nextRowGroup.Add(1) - 1
	if idx >= int64(len(d.s.rowGroups)) {
		return 0, io.EOF
	}

	rowGroup := d.s.rowGroups[idx]
	chunks := rowGroup.ColumnChunks()
	for i, chunkIdx := range d.s.chunkIndex {
		if err := d.readChunk(ctx, chunks[chunkIdx], i); err != nil {
			return 0, fmt.Errorf("column %q: %w", d.cols[i].Name, err)
		}
	}

	rows := int(rowGroup.NumRows())
	size := d.s.batchSize
	if size <= 0 {
		size = defaultBatchRows
	}
	batch := record.Batch{Columns: make([]record.Column, len(d.cols))}
	for lo := 0; lo < rows; lo += size {
		hi := min(lo+size, rows)
		batch.Rows = hi - lo
		for i := range d.cols {
			batch.Columns[i] = d.slice(i, lo, hi)
		}
		if err := fn(batch); err != nil {
			return 0, err
		}
	}
	return int64(rows), nil
}

// slice is column i's rows lo to hi.
func (d *batchDecoder) slice(i, lo, hi int) record.Column {
	col, v := d.cols[i], &d.vecs[i]
	if v.hasNull {
		col.Valid = v.valid[lo:hi]
	}
	switch col.Kind { //nolint:exhaustive // Only the kinds newBatchDecoder assigns.
	case record.KindBool:
		col.Bools = v.bools[lo:hi]
	case record.KindInt64:
		col.Ints = v.ints[lo:hi]
	case record.KindFloat64:
		col.Floats = v.floats[lo:hi]
	default:
		col.Data, col.Offsets = v.data, v.offs[lo:hi+1]
	}
	return col
}

// readChunk reads every page of one column chunk into the column's vector.
func (d *batchDecoder) readChunk(ctx context.Context, chunk parquetgo.ColumnChunk, i int) error {
	v := &d.vecs[i]
	*v = vector{
		valid: v.valid[:0], ints: v.ints[:0], floats: v.floats[:0], bools: v.bools[:0],
		data: v.data[:0], offs: append(v.offs[:0], 0),
	}

	pages := chunk.Pages()
	defer pages.Close()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		page, err := pages.ReadPage()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		err = d.appendPage(v, page, d.s.columnMeta[i])
		parquetgo.Release(page)
		if err != nil {
			return err
		}
	}
}

// appendPage adds one page's rows to v: the page holds only the non-null values, with definition
// levels saying where the nulls fall, so the values are spread out to one entry per row.
func (d *batchDecoder) appendPage(v *vector, page parquetgo.Page, meta columnMeta) error {
	rows := int(page.NumValues())
	var levels []byte
	if meta.optional && page.NumNulls() > 0 {
		levels = page.DefinitionLevels()
		v.hasNull = true
	}
	v.valid = growBools(v.valid, rows, levels)

	var next func() error
	data := page.Data()
	if dict := page.Dictionary(); dict != nil {
		indexes := data.Int32()
		n := 0
		next = func() error {
			ix := indexes[n]
			n++
			if ix < 0 || int(ix) >= dict.Len() {
				return fmt.Errorf("%w: %d of %d", errCorruptIndex, ix, dict.Len())
			}
			appendDictValue(v, dict.Index(ix), meta.kind, meta.logicalType)
			return nil
		}
	} else {
		next = plainReader(v, data, meta)
	}

	for r := range rows {
		if levels != nil && levels[r] == 0 {
			appendNull(v, meta.kind)
			continue
		}
		if err := next(); err != nil {
			return err
		}
	}
	return nil
}

// growBools appends one entry per row to valid: true unless levels marks the row null.
func growBools(valid []bool, rows int, levels []byte) []bool {
	for r := range rows {
		valid = append(valid, levels == nil || levels[r] != 0)
	}
	return valid
}

// appendNull adds the placeholder entry a null row holds.
func appendNull(v *vector, kind parquetgo.Kind) {
	switch kind { //nolint:exhaustive // Only the kinds newBatchDecoder accepts.
	case parquetgo.Boolean:
		v.bools = append(v.bools, false)
	case parquetgo.Int32, parquetgo.Int64:
		v.ints = append(v.ints, 0)
	case parquetgo.Float, parquetgo.Double:
		v.floats = append(v.floats, 0)
	default:
		v.offs = append(v.offs, uint32(len(v.data))) //nolint:gosec // Bounded by a row group's size.
	}
}

// plainReader returns a function that appends the page's next non-null value to v.
func plainReader(v *vector, data encoding.Values, meta columnMeta) func() error {
	unsigned32 := meta.kind == parquetgo.Int32 && semanticOf(meta.logicalType) == record.SemanticUnsigned
	n := 0
	switch meta.kind { //nolint:exhaustive // Only the kinds newBatchDecoder accepts.
	case parquetgo.Boolean:
		packed := data.Boolean()
		return func() error {
			v.bools = append(v.bools, packed[n/bitsPerByte]>>(n%bitsPerByte)&1 == 1)
			n++
			return nil
		}
	case parquetgo.Int32:
		vals := data.Int32()
		return func() error {
			if unsigned32 {
				v.ints = append(v.ints, int64(uint32(vals[n]))) //nolint:gosec // Reads the bits as unsigned.
			} else {
				v.ints = append(v.ints, int64(vals[n]))
			}
			n++
			return nil
		}
	case parquetgo.Int64:
		vals := data.Int64()
		return func() error { v.ints = append(v.ints, vals[n]); n++; return nil }
	case parquetgo.Float:
		vals := data.Float()
		return func() error { v.floats = append(v.floats, float64(vals[n])); n++; return nil }
	case parquetgo.Double:
		vals := data.Double()
		return func() error { v.floats = append(v.floats, vals[n]); n++; return nil }
	case parquetgo.FixedLenByteArray:
		bytes, size := data.FixedLenByteArray()
		return func() error {
			v.data = append(v.data, bytes[n*size:(n+1)*size]...)
			v.offs = append(v.offs, uint32(len(v.data))) //nolint:gosec // Bounded by a row group's size.
			n++
			return nil
		}
	default:
		bytes, offsets := data.ByteArray()
		return func() error {
			v.data = append(v.data, bytes[offsets[n]:offsets[n+1]]...)
			v.offs = append(v.offs, uint32(len(v.data))) //nolint:gosec // Bounded by a row group's size.
			n++
			return nil
		}
	}
}

// appendDictValue adds a dictionary entry to v.
func appendDictValue(v *vector, val parquetgo.Value, kind parquetgo.Kind, lt *format.LogicalType) {
	switch kind { //nolint:exhaustive // Only the kinds newBatchDecoder accepts.
	case parquetgo.Boolean:
		v.bools = append(v.bools, val.Boolean())
	case parquetgo.Int32:
		if semanticOf(lt) == record.SemanticUnsigned {
			v.ints = append(v.ints, int64(val.Uint32()))
		} else {
			v.ints = append(v.ints, int64(val.Int32()))
		}
	case parquetgo.Int64:
		v.ints = append(v.ints, val.Int64())
	case parquetgo.Float:
		v.floats = append(v.floats, float64(val.Float()))
	case parquetgo.Double:
		v.floats = append(v.floats, val.Double())
	default:
		v.data = append(v.data, val.ByteArray()...)
		v.offs = append(v.offs, uint32(len(v.data))) //nolint:gosec // Bounded by a row group's size.
	}
}
