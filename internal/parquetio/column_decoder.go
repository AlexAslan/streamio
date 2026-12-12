package parquetio

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"

	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"

	"github.com/AlexAslan/streamio/internal/formatio"
	"github.com/AlexAslan/streamio/internal/options"
)

// errCorruptDictionary reports a dictionary-encoded page whose indexes point outside its dictionary.
var errCorruptDictionary = errors.New("parquet: corrupt dictionary page")

// columnDecoder reads row groups column by column, handing each page's values on as typed vectors
// rather than building a record per row. It implements formatio.SplittableColumnDecoder.
type columnDecoder struct {
	s         *sharedState
	renderers []formatio.Renderer

	// These buffers are reused page after page. dictCounts is kept all zero between pages.
	fixed      []uint64
	offsets    []uint32
	keyData    []byte
	weights    []int64
	dictCounts []int64
	used       []int32
}

// NewColumnDecoder opens src for column-wise reading. It returns formatio.ErrNotColumnar for a file
// with nested, repeated or unsupported columns, which have to be read as records.
//
//nolint:ireturn // formatio.ColumnDecoder is the constructor type streamio's format registry stores.
func NewColumnDecoder(cfg options.Config, src options.Source) (formatio.ColumnDecoder, error) {
	s, err := openShared(cfg, src)
	if err != nil {
		return nil, err
	}
	return s.newColumnDecoder()
}

func (s *sharedState) newColumnDecoder() (*columnDecoder, error) {
	if len(s.mapOrder) > 0 {
		return nil, formatio.ErrNotColumnar
	}

	renderers := make([]formatio.Renderer, len(s.leafPaths))
	for i, path := range s.leafPaths {
		meta := s.columnMeta[i]
		if len(path) != 1 || meta.repeated || s.chunkIndex[i] < 0 {
			return nil, formatio.ErrNotColumnar
		}
		switch meta.kind { //nolint:exhaustive // Int96 and the rest are read as records.
		case parquetgo.Boolean, parquetgo.Int32, parquetgo.Int64, parquetgo.Float, parquetgo.Double,
			parquetgo.ByteArray, parquetgo.FixedLenByteArray:
		default:
			return nil, formatio.ErrNotColumnar
		}
		renderers[i] = keyRenderer{kind: meta.kind, logicalType: meta.logicalType}
	}
	return &columnDecoder{s: s, renderers: renderers}, nil
}

// Split returns up to limit decoders over the same file, this one first, capped at the row-group
// count since a row group is the smallest unit claimed.
func (d *columnDecoder) Split(limit int) []formatio.ColumnDecoder {
	n := max(min(limit, len(d.s.rowGroups)), 1)

	decoders := make([]formatio.ColumnDecoder, 0, n)
	decoders = append(decoders, d)
	for range n - 1 {
		decoders = append(decoders, &columnDecoder{s: d.s, renderers: d.renderers})
	}
	return decoders
}

// Close does nothing: the decoder holds no reader between units.
func (d *columnDecoder) Close() error { return nil }

// NextUnit reads the next unclaimed row group, passing each of its columns to fn page by page.
func (d *columnDecoder) NextUnit(ctx context.Context, fn func(formatio.Column) error) (int64, error) {
	idx := d.s.nextRowGroup.Add(1) - 1
	if idx >= int64(len(d.s.rowGroups)) {
		return 0, io.EOF
	}

	rowGroup := d.s.rowGroups[idx]
	chunks := rowGroup.ColumnChunks()
	for i, chunkIdx := range d.s.chunkIndex {
		if err := d.readChunk(ctx, chunks[chunkIdx], i, fn); err != nil {
			return 0, err
		}
	}
	return rowGroup.NumRows(), nil
}

// readChunk passes one column chunk's pages to fn.
func (d *columnDecoder) readChunk(
	ctx context.Context, chunk parquetgo.ColumnChunk, leaf int, fn func(formatio.Column) error,
) error {
	pages := chunk.Pages()
	defer pages.Close()

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		page, err := pages.ReadPage()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}

		col := formatio.Column{
			Name:   d.s.leafPaths[leaf][0],
			Render: d.renderers[leaf],
			Rows:   int(page.NumValues()),
			Nulls:  int(page.NumNulls()),
		}
		if err = d.fill(&col, page, d.s.columnMeta[leaf].kind); err != nil {
			parquetgo.Release(page)
			return fmt.Errorf("column %q: %w", col.Name, err)
		}
		err = fn(col)
		parquetgo.Release(page)
		if err != nil {
			return err
		}
	}
}

// fill points col's vectors at page's values, counting a dictionary page's indexes down to the
// distinct values it uses.
func (d *columnDecoder) fill(col *formatio.Column, page parquetgo.Page, kind parquetgo.Kind) error {
	data := page.Data()

	if dict := page.Dictionary(); dict != nil {
		return d.fillDictionary(col, dict, data.Int32(), kind)
	}

	switch kind { //nolint:exhaustive // Int96 and the like are declined by newColumnDecoder.
	case parquetgo.Boolean:
		d.fillBooleans(col, data.Boolean(), int(page.NumValues()-page.NumNulls()))
	case parquetgo.Int32:
		d.fixed = d.fixed[:0]
		for _, v := range data.Int32() {
			d.fixed = append(d.fixed, fixedBits(int64(v)))
		}
		col.Fixed = d.fixed
	case parquetgo.Int64:
		d.fixed = d.fixed[:0]
		for _, v := range data.Int64() {
			d.fixed = append(d.fixed, fixedBits(v))
		}
		col.Fixed = d.fixed
	case parquetgo.Float:
		d.fixed = d.fixed[:0]
		for _, v := range data.Float() {
			d.fixed = append(d.fixed, uint64(math.Float32bits(v)))
		}
		col.Fixed = d.fixed
	case parquetgo.Double:
		d.fixed = d.fixed[:0]
		for _, v := range data.Double() {
			d.fixed = append(d.fixed, math.Float64bits(v))
		}
		col.Fixed = d.fixed
	case parquetgo.ByteArray:
		col.Data, col.Offsets = data.ByteArray()
		if col.Offsets == nil {
			col.Offsets = []uint32{0}
		}
	case parquetgo.FixedLenByteArray:
		bytes, size := data.FixedLenByteArray()
		d.offsets = append(d.offsets[:0], 0)
		for off := size; size > 0 && off <= len(bytes); off += size {
			d.offsets = append(d.offsets, uint32(off)) //nolint:gosec // Bounded by a page's size.
		}
		col.Data, col.Offsets = bytes, d.offsets
	}
	return nil
}

// fillBooleans passes on the two values with how often each occurs, leaving out one that never does.
func (d *columnDecoder) fillBooleans(col *formatio.Column, packed []byte, count int) {
	ones := 0
	for i, b := range packed {
		if (i+1)*8 > count {
			b &= byte(1<<(count-i*8)) - 1
		}
		ones += bits.OnesCount8(b)
	}

	d.fixed, d.weights = d.fixed[:0], d.weights[:0]
	if count-ones > 0 {
		d.fixed, d.weights = append(d.fixed, 0), append(d.weights, int64(count-ones))
	}
	if ones > 0 {
		d.fixed, d.weights = append(d.fixed, 1), append(d.weights, int64(ones))
	}
	col.Fixed, col.Weights = d.fixed, d.weights
}

// fillDictionary counts how often each dictionary entry is used and passes on only the used ones,
// each with its count.
func (d *columnDecoder) fillDictionary(
	col *formatio.Column, dict parquetgo.Dictionary, indexes []int32, kind parquetgo.Kind,
) error {
	if size := dict.Len(); size > len(d.dictCounts) {
		d.dictCounts = append(d.dictCounts, make([]int64, size-len(d.dictCounts))...)
	}

	d.used = d.used[:0]
	for _, ix := range indexes {
		if ix < 0 || int(ix) >= dict.Len() {
			// A corrupt page: clear what was counted so the next page starts clean.
			for _, used := range d.used {
				d.dictCounts[used] = 0
			}
			return fmt.Errorf("%w: dictionary index %d outside %d entries", errCorruptDictionary, ix, dict.Len())
		}
		if d.dictCounts[ix] == 0 {
			d.used = append(d.used, ix)
		}
		d.dictCounts[ix]++
	}

	fixed := kind != parquetgo.ByteArray && kind != parquetgo.FixedLenByteArray
	d.weights = d.weights[:0]
	d.fixed, d.offsets, d.keyData = d.fixed[:0], append(d.offsets[:0], 0), d.keyData[:0]
	for _, ix := range d.used {
		v := dict.Index(ix)
		if fixed {
			d.fixed = append(d.fixed, valueBits(v, kind))
		} else {
			d.keyData = append(d.keyData, v.ByteArray()...)
			d.offsets = append(d.offsets, uint32(len(d.keyData))) //nolint:gosec // Bounded by a page's size.
		}
		d.weights = append(d.weights, d.dictCounts[ix])
		d.dictCounts[ix] = 0
	}

	col.Weights = d.weights
	if fixed {
		col.Fixed, col.Offsets = d.fixed, nil
		return nil
	}
	col.Data, col.Offsets = d.keyData, d.offsets
	return nil
}

// fixedBits is the 64-bit pattern a signed integer is counted under.
func fixedBits(v int64) uint64 { return uint64(v) } //nolint:gosec // Deliberate: the bits are the key.

// valueBits is the 64-bit pattern a fixed-width value is counted under.
func valueBits(v parquetgo.Value, kind parquetgo.Kind) uint64 {
	switch kind { //nolint:exhaustive // Only fixed-width kinds reach here.
	case parquetgo.Int32:
		return fixedBits(int64(v.Int32()))
	case parquetgo.Int64:
		return fixedBits(v.Int64())
	case parquetgo.Float:
		return uint64(math.Float32bits(v.Float()))
	default:
		return math.Float64bits(v.Double())
	}
}

// keyRenderer renders a counted key as the text the record path would have produced for the value.
type keyRenderer struct {
	logicalType *format.LogicalType
	kind        parquetgo.Kind
}

// AppendKey rebuilds the Parquet value from its raw bits and renders it through the same
// classification the record decoder uses, so both paths agree on every value's text.
func (r keyRenderer) AppendKey(dst, key []byte) []byte {
	var v parquetgo.Value
	switch r.kind { //nolint:exhaustive // Only kinds newColumnDecoder accepts reach here.
	case parquetgo.Boolean:
		v = parquetgo.BooleanValue(le64(key) != 0)
	case parquetgo.Int32:
		v = parquetgo.Int32Value(int32(int64(le64(key)))) //nolint:gosec // Reverses the widening done when counting.
	case parquetgo.Int64:
		v = parquetgo.Int64Value(int64(le64(key))) //nolint:gosec // Reverses the bit pattern used as the key.
	case parquetgo.Float:
		v = parquetgo.FloatValue(math.Float32frombits(uint32(le64(key)))) //nolint:gosec // The key holds a 32-bit pattern.
	case parquetgo.Double:
		v = parquetgo.DoubleValue(math.Float64frombits(le64(key)))
	case parquetgo.FixedLenByteArray:
		v = parquetgo.FixedLenByteArrayValue(key)
	default:
		v = parquetgo.ByteArrayValue(key)
	}

	rec := scalarValue(v, r.logicalType)
	if text, ok := rec.AppendText(dst); ok {
		return text
	}
	return dst
}

func le64(b []byte) uint64 {
	_ = b[7]
	return uint64(b[0]) | uint64(b[1])<<8 | uint64(b[2])<<16 | uint64(b[3])<<24 |
		uint64(b[4])<<32 | uint64(b[5])<<40 | uint64(b[6])<<48 | uint64(b[7])<<56
}
