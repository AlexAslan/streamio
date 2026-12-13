package arrowio

import (
	"context"
	"fmt"
	"io"
	"math"
	"math/bits"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"github.com/AlexAslan/streamio/internal/formatio"
	"github.com/AlexAslan/streamio/internal/options"
	"github.com/AlexAslan/streamio/record"
)

// millisPerDay converts a Date64 value to the day count record.SemanticDate carries.
const millisPerDay = 24 * 60 * 60 * 1000

// columnDecoder reads record batches column by column, handing each column's non-null values on as
// typed vectors. It implements formatio.SplittableColumnDecoder.
type columnDecoder struct {
	s         *sharedState
	columns   []columnMeta
	renderers []formatio.Renderer

	// These buffers are reused column after column.
	fixed   []uint64
	weights []int64
	offsets []uint32
	data    []byte
}

// NewColumnDecoder opens src for column-wise reading. It returns formatio.ErrNotColumnar for a file
// with list, struct or otherwise unsupported columns, which have to be read as records.
//
//nolint:ireturn // formatio.ColumnDecoder is the constructor type streamio's format registry stores.
func NewColumnDecoder(cfg options.Config, src options.Source) (formatio.ColumnDecoder, error) {
	s, err := openShared(cfg, src)
	if err != nil {
		return nil, err
	}

	// Only the columns a profile asks for are read, so an unsupported column nobody asked for does
	// not force the record path.
	var columns []columnMeta
	var renderers []formatio.Renderer
	for i, f := range s.schema.Fields() {
		if !selects(cfg.Profile.Columns, f.Name) {
			continue
		}
		kind, semantic, classifyErr := classify(f.Type)
		if classifyErr != nil || kind == record.KindMap || kind == record.KindList {
			return nil, formatio.ErrNotColumnar
		}
		columns = append(columns, columnMeta{name: f.Name, dataType: f.Type, kind: kind, semantic: semantic, index: i})
		renderers = append(renderers, keyRenderer{kind: kind, semantic: semantic})
	}
	return &columnDecoder{s: s, columns: columns, renderers: renderers}, nil
}

// selects reports whether the columns a profile names include the top-level field, directly or by
// naming something nested under it. An empty list selects every field.
func selects(names []string, field string) bool {
	if len(names) == 0 {
		return true
	}
	for _, n := range names {
		if n == field || strings.HasPrefix(n, field+".") || strings.HasPrefix(field, n+".") {
			return true
		}
	}
	return false
}

// Split returns up to limit decoders over the same file, this one first, capped at the record-batch
// count since a batch is the smallest unit claimed.
func (d *columnDecoder) Split(limit int) []formatio.ColumnDecoder {
	n := max(min(limit, d.s.numRecords), 1)

	decoders := make([]formatio.ColumnDecoder, 0, n)
	decoders = append(decoders, d)
	for range n - 1 {
		decoders = append(decoders, &columnDecoder{s: d.s, columns: d.columns, renderers: d.renderers})
	}
	return decoders
}

// Close does nothing: the decoder holds no batch between units.
func (d *columnDecoder) Close() error { return nil }

// NextUnit claims the next unread record batch and passes each of its columns to fn.
func (d *columnDecoder) NextUnit(ctx context.Context, fn func(formatio.Column) error) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	idx := d.s.nextBatch.Add(1) - 1
	if idx >= int64(d.s.numRecords) {
		return 0, io.EOF
	}

	batch, err := d.s.reader.RecordBatchAt(int(idx))
	if err != nil {
		return 0, fmt.Errorf("arrow: record batch %d: %w", idx, err)
	}
	defer batch.Release()

	for c, meta := range d.columns {
		arr := batch.Column(meta.index)
		col := formatio.Column{Name: meta.name, Render: d.renderers[c], Rows: arr.Len(), Nulls: arr.NullN()}
		if err = d.fill(&col, arr, meta.kind); err != nil {
			return 0, fmt.Errorf("field %q: %w", meta.name, err)
		}
		if err = fn(col); err != nil {
			return 0, err
		}
	}
	return batch.NumRows(), nil
}

// fill points col at arr's non-null values.
func (d *columnDecoder) fill(col *formatio.Column, arr arrow.Array, kind record.Kind) error {
	d.fixed = d.fixed[:0]

	switch a := arr.(type) {
	case *array.Boolean:
		d.fillBooleans(col, a)
		return nil
	case *array.Int8:
		d.fixed = appendInts(d.fixed, a.Int8Values(), arr)
	case *array.Int16:
		d.fixed = appendInts(d.fixed, a.Int16Values(), arr)
	case *array.Int32:
		d.fixed = appendInts(d.fixed, a.Int32Values(), arr)
	case *array.Int64:
		d.fixed = appendInts(d.fixed, a.Int64Values(), arr)
	case *array.Uint8:
		d.fixed = appendInts(d.fixed, a.Uint8Values(), arr)
	case *array.Uint16:
		d.fixed = appendInts(d.fixed, a.Uint16Values(), arr)
	case *array.Uint32:
		d.fixed = appendInts(d.fixed, a.Uint32Values(), arr)
	case *array.Uint64:
		d.fixed = appendInts(d.fixed, a.Uint64Values(), arr)
	case *array.Date32:
		d.fixed = appendInts(d.fixed, a.Date32Values(), arr)
	case *array.Timestamp:
		d.fixed = appendInts(d.fixed, a.TimestampValues(), arr)
	case *array.Date64:
		for i, v := range a.Date64Values() {
			if !arr.IsNull(i) {
				d.fixed = append(d.fixed, uint64(int64(v)/millisPerDay)) //nolint:gosec // The bits are the key.
			}
		}
	case *array.Float32:
		for i, v := range a.Float32Values() {
			if !arr.IsNull(i) {
				d.fixed = append(d.fixed, uint64(math.Float32bits(v)))
			}
		}
	case *array.Float64:
		for i, v := range a.Float64Values() {
			if !arr.IsNull(i) {
				d.fixed = append(d.fixed, math.Float64bits(v))
			}
		}
	default:
		if kind != record.KindBytes {
			return fmt.Errorf("%w: %T", errUnsupportedArrowType, arr)
		}
		d.fillBytes(col, arr)
		return nil
	}

	col.Fixed = d.fixed
	return nil
}

// fillBytes points col at arr's non-null strings or binaries. With no nulls it uses the array's own
// bytes and only rebases the offsets, and otherwise it copies the non-null values into one buffer.
func (d *columnDecoder) fillBytes(col *formatio.Column, arr arrow.Array) {
	if arr.NullN() == 0 && d.fillBytesInPlace(col, arr) {
		return
	}

	d.data, d.offsets = d.data[:0], append(d.offsets[:0], 0)
	for i := range arr.Len() {
		if arr.IsNull(i) {
			continue
		}
		d.data = appendBytesAt(d.data, arr, i)
		d.offsets = append(d.offsets, uint32(len(d.data))) //nolint:gosec // Bounded by a batch's size.
	}
	col.Data, col.Offsets = d.data, d.offsets
}

// fillBytesInPlace is fillBytes without the copy, reporting false for an array it can't do that for.
func (d *columnDecoder) fillBytesInPlace(col *formatio.Column, arr arrow.Array) bool {
	var ok bool
	switch a := arr.(type) {
	case *array.String:
		d.offsets, ok = rebase(d.offsets[:0], a.ValueOffsets())
		col.Data = a.ValueBytes()
	case *array.Binary:
		d.offsets, ok = rebase(d.offsets[:0], a.ValueOffsets())
		col.Data = a.ValueBytes()
	case *array.LargeString:
		d.offsets, ok = rebase(d.offsets[:0], a.ValueOffsets())
		col.Data = a.ValueBytes()
	case *array.LargeBinary:
		d.offsets, ok = rebase(d.offsets[:0], a.ValueOffsets())
		col.Data = a.ValueBytes()
	}
	col.Offsets = d.offsets
	return ok
}

// rebase writes offsets into dst relative to the first one, which is where a sliced array's bytes
// begin. It reports false if they do not fit in 32 bits.
func rebase[T int32 | int64](dst []uint32, offsets []T) ([]uint32, bool) {
	if len(offsets) == 0 || int64(offsets[len(offsets)-1]-offsets[0]) > math.MaxUint32 {
		return dst, false
	}
	base := offsets[0]
	for _, o := range offsets {
		dst = append(dst, uint32(o-base))
	}
	return dst, true
}

// appendBytesAt appends the string or binary at row i without allocating.
func appendBytesAt(dst []byte, arr arrow.Array, i int) []byte {
	switch a := arr.(type) {
	case *array.String:
		return append(dst, a.Value(i)...)
	case *array.LargeString:
		return append(dst, a.Value(i)...)
	case *array.Binary:
		return append(dst, a.Value(i)...)
	case *array.LargeBinary:
		return append(dst, a.Value(i)...)
	default:
		return append(dst, arr.ValueStr(i)...)
	}
}

// fillBooleans passes on the two values with how often each occurs, leaving out one that never does.
func (d *columnDecoder) fillBooleans(col *formatio.Column, a *array.Boolean) {
	present, ones := a.Len()-a.NullN(), int64(0)
	if buf := a.Data().Buffers()[1]; a.NullN() == 0 && a.Data().Offset() == 0 && buf != nil {
		// Whole bytes by popcount, then the bits left in the last one.
		bitmap := buf.Bytes()
		full := a.Len() / bitsPerByte
		for _, b := range bitmap[:full] {
			ones += int64(bits.OnesCount8(b))
		}
		if rest := a.Len() % bitsPerByte; rest > 0 {
			ones += int64(bits.OnesCount8(bitmap[full] & (1<<rest - 1)))
		}
	} else {
		for i := range a.Len() {
			if !a.IsNull(i) && a.Value(i) {
				ones++
			}
		}
	}
	zeros := int64(present) - ones

	d.fixed, d.weights = d.fixed[:0], d.weights[:0]
	if zeros > 0 {
		d.fixed, d.weights = append(d.fixed, 0), append(d.weights, zeros)
	}
	if ones > 0 {
		d.fixed, d.weights = append(d.fixed, 1), append(d.weights, ones)
	}
	col.Fixed, col.Weights = d.fixed, d.weights
}

const bitsPerByte = 8

type integer interface {
	~int8 | ~int16 | ~int32 | ~int64 | ~uint8 | ~uint16 | ~uint32 | ~uint64
}

// appendInts appends each non-null value's 64-bit pattern, sign-extending the signed types.
func appendInts[T integer](dst []uint64, values []T, arr arrow.Array) []uint64 {
	if arr.NullN() == 0 {
		for _, v := range values {
			dst = append(dst, uint64(v))
		}
		return dst
	}
	for i, v := range values {
		if !arr.IsNull(i) {
			dst = append(dst, uint64(v))
		}
	}
	return dst
}

// keyRenderer renders a counted key as the text the record path produces for the value.
type keyRenderer struct {
	kind     record.Kind
	semantic record.Semantic
}

// AppendKey rebuilds the canonical value from its raw bits and renders it, so both paths agree on
// every value's text.
func (r keyRenderer) AppendKey(dst, key []byte) []byte {
	var v record.Value
	switch r.kind { //nolint:exhaustive // Nested kinds are declined by NewColumnDecoder.
	case record.KindBool:
		v = record.Bool(le64(key) != 0)
	case record.KindInt64:
		v = record.Int64(int64(le64(key)), r.semantic) //nolint:gosec // Reverses the bit pattern used as the key.
	case record.KindFloat64:
		if r.semantic == record.SemanticFloat32 {
			v = record.Float32(math.Float32frombits(uint32(le64(key)))) //nolint:gosec // A 32-bit pattern.
		} else {
			v = record.Float64(math.Float64frombits(le64(key)))
		}
	default:
		v = record.Bytes(key)
	}

	if text, ok := v.AppendText(dst); ok {
		return text
	}
	return dst
}

func le64(b []byte) uint64 {
	_ = b[7]
	return uint64(b[0]) | uint64(b[1])<<8 | uint64(b[2])<<16 | uint64(b[3])<<24 |
		uint64(b[4])<<32 | uint64(b[5])<<40 | uint64(b[6])<<48 | uint64(b[7])<<56
}
