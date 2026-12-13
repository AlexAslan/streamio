package parquetio

import (
	"errors"
	"fmt"
	"io"
	"sync/atomic"

	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/encoding"

	"github.com/AlexAslan/streamio/record"
)

// byteMode is how a vector holds its byte strings.
type byteMode uint8

const (
	// modeUndecided means no string has been added yet, only nulls.
	modeUndecided byteMode = iota
	// modeDict means every string so far came from one dictionary and the vector holds indexes.
	modeDict
	// modePlain means the vector holds the strings themselves.
	modePlain
)

// vector is one column of the batch being read, with a value (or a placeholder) per row.
type vector struct {
	// dict is the dictionary idx points into, while mode is modeDict.
	dict    *dictionary
	valid   []bool
	ints    []int64
	floats  []float64
	bools   []bool
	data    []byte
	offs    []uint32
	idx     []int32
	hasNull bool
	mode    byteMode
}

func (v *vector) reset() {
	v.valid, v.ints, v.floats, v.bools = v.valid[:0], v.ints[:0], v.floats[:0], v.bools[:0]
	v.data, v.offs, v.idx = v.data[:0], append(v.offs[:0], 0), v.idx[:0]
	v.dict, v.hasNull, v.mode = nil, false, modeUndecided
}

// column points col at the vector's rows.
func (v *vector) column(col record.Column) record.Column {
	if v.hasNull {
		col.Valid = v.valid
	}
	switch col.Kind { //nolint:exhaustive // Only the kinds newBatchDecoder assigns.
	case record.KindBool:
		col.Bools = v.bools
	case record.KindInt64:
		col.Ints = v.ints
	case record.KindFloat64:
		col.Floats = v.floats
	default:
		if v.mode == modeDict {
			col.Indexes, col.DictData, col.DictOffsets, col.DictID = v.idx, v.dict.data, v.dict.offs, v.dict.id
		} else {
			col.Data, col.Offsets = v.data, v.offs
		}
	}
	return col
}

// dictionary is a column chunk's dictionary, unpacked once into typed slices.
type dictionary struct {
	source parquetgo.Dictionary
	ints   []int64
	floats []float64
	bools  []bool
	data   []byte
	offs   []uint32
	id     uint64
}

// dictIDs numbers dictionaries across every decoder, so no two share an ID.
//
//nolint:gochecknoglobals // A process-wide counter is the only way to keep IDs unique across decoders.
var dictIDs atomic.Uint64

func newDictionary(d parquetgo.Dictionary, meta columnMeta) *dictionary {
	out := &dictionary{source: d, id: dictIDs.Add(1), offs: []uint32{0}}
	unsigned := semanticOf(meta.logicalType) == record.SemanticUnsigned
	for i := range d.Len() {
		val := d.Index(int32(i))
		switch meta.kind { //nolint:exhaustive // Only the kinds newBatchDecoder accepts.
		case parquetgo.Boolean:
			out.bools = append(out.bools, val.Boolean())
		case parquetgo.Int32:
			if unsigned {
				out.ints = append(out.ints, int64(val.Uint32()))
			} else {
				out.ints = append(out.ints, int64(val.Int32()))
			}
		case parquetgo.Int64:
			out.ints = append(out.ints, val.Int64())
		case parquetgo.Float:
			out.floats = append(out.floats, float64(val.Float()))
		case parquetgo.Double:
			out.floats = append(out.floats, val.Double())
		default:
			out.data = append(out.data, val.ByteArray()...)
			out.offs = append(out.offs, uint32(len(out.data))) //nolint:gosec // Bounded by a page's size.
		}
	}
	return out
}

// pageCursor walks one column chunk's pages, handing out rows a few at a time.
type pageCursor struct {
	pages parquetgo.Pages
	page  parquetgo.Page
	dict  *dictionary

	// The current page's values, of which only the set matching the column's kind is used.
	levels []byte
	// reps and defs are a repeated leaf's levels, one pair per slot.
	reps, defs []byte
	indexes    []int32
	bools      []byte
	i32        []int32
	i64        []int64
	f32        []float32
	f64        []float64
	bytes      []byte
	offsets    []uint32
	meta       columnMeta
	fixed      int

	// left is how many rows the page has not given out, and next the next non-null value.
	left, next int
	// rowOfPage is how far into the page's rows the cursor is, for reading its definition levels.
	rowOfPage int
	unsigned  bool
	eof       bool
}

func (c *pageCursor) open(chunk parquetgo.ColumnChunk, meta columnMeta) {
	*c = pageCursor{pages: chunk.Pages(), meta: meta, unsigned: semanticOf(meta.logicalType) == record.SemanticUnsigned}
}

func (c *pageCursor) close() {
	c.releasePage()
	if c.pages != nil {
		_ = c.pages.Close()
		c.pages = nil
	}
}

func (c *pageCursor) releasePage() {
	if c.page != nil {
		parquetgo.Release(c.page)
		c.page = nil
	}
}

// load reads the next page and unpacks its values, reporting false once the chunk has no more.
func (c *pageCursor) load() (bool, error) {
	c.releasePage()
	page, err := c.pages.ReadPage()
	if errors.Is(err, io.EOF) {
		c.eof = true
		return false, nil
	}
	if err != nil {
		return false, err
	}
	c.page = page
	c.left, c.next, c.rowOfPage = int(page.NumValues()), 0, 0
	c.levels, c.reps, c.defs = nil, nil, nil
	switch {
	case c.meta.maxRep > 0:
		c.reps, c.defs = page.RepetitionLevels(), page.DefinitionLevels()
	case c.meta.optional && page.NumNulls() > 0:
		c.levels = page.DefinitionLevels()
	}

	data := page.Data()
	if d := page.Dictionary(); d != nil {
		if c.dict == nil || c.dict.source != d {
			c.dict = newDictionary(d, c.meta)
		}
		c.indexes = data.Int32()
		return true, nil
	}
	c.indexes = nil
	c.unpack(data)
	return true, nil
}

func (c *pageCursor) unpack(data encoding.Values) {
	switch c.meta.kind { //nolint:exhaustive // Only the kinds newBatchDecoder accepts.
	case parquetgo.Boolean:
		c.bools = data.Boolean()
	case parquetgo.Int32:
		c.i32 = data.Int32()
	case parquetgo.Int64:
		c.i64 = data.Int64()
	case parquetgo.Float:
		c.f32 = data.Float()
	case parquetgo.Double:
		c.f64 = data.Double()
	case parquetgo.FixedLenByteArray:
		var size int
		c.bytes, size = data.FixedLenByteArray()
		c.fixed = size
	default:
		c.bytes, c.offsets = data.ByteArray()
	}
}

// read appends the next n rows to v.
func (c *pageCursor) read(v *vector, n int) error {
	for n > 0 {
		if c.left == 0 {
			ok, err := c.load()
			if err != nil {
				return err
			}
			if !ok {
				return fmt.Errorf("%w: chunk ended %d rows short", io.ErrUnexpectedEOF, n)
			}
			continue
		}
		m := min(n, c.left)
		if err := c.rows(v, m); err != nil {
			return err
		}
		c.left -= m
		n -= m
	}
	return nil
}

// rows appends the next m rows of the current page to v.
func (c *pageCursor) rows(v *vector, m int) error {
	for range m {
		present := c.levels == nil || c.levels[c.rowOfPage] != 0
		c.rowOfPage++
		v.valid = append(v.valid, present)
		if !present {
			v.hasNull = true
			c.appendNull(v)
			continue
		}
		if err := c.appendValue(v); err != nil {
			return err
		}
		c.next++
	}
	return nil
}

func (c *pageCursor) appendNull(v *vector) {
	switch c.meta.kind { //nolint:exhaustive // Only the kinds newBatchDecoder accepts.
	case parquetgo.Boolean:
		v.bools = append(v.bools, false)
	case parquetgo.Int32, parquetgo.Int64:
		v.ints = append(v.ints, 0)
	case parquetgo.Float, parquetgo.Double:
		v.floats = append(v.floats, 0)
	default:
		// A null holds a placeholder in both forms until the vector settles on one.
		if v.mode != modePlain {
			v.idx = append(v.idx, 0)
		}
		if v.mode != modeDict {
			v.offs = append(v.offs, uint32(len(v.data))) //nolint:gosec // Bounded by a batch's size.
		}
	}
}

func (c *pageCursor) appendValue(v *vector) error {
	if c.indexes != nil {
		ix := c.indexes[c.next]
		if ix < 0 || int(ix) >= c.dict.source.Len() {
			return fmt.Errorf("%w: %d of %d", errCorruptIndex, ix, c.dict.source.Len())
		}
		c.appendDictValue(v, ix)
		return nil
	}

	switch c.meta.kind { //nolint:exhaustive // Only the kinds newBatchDecoder accepts.
	case parquetgo.Boolean:
		v.bools = append(v.bools, c.bools[c.next/bitsPerByte]>>(c.next%bitsPerByte)&1 == 1)
	case parquetgo.Int32:
		if c.unsigned {
			v.ints = append(v.ints, int64(uint32(c.i32[c.next]))) //nolint:gosec // Reads the bits as unsigned.
		} else {
			v.ints = append(v.ints, int64(c.i32[c.next]))
		}
	case parquetgo.Int64:
		v.ints = append(v.ints, c.i64[c.next])
	case parquetgo.Float:
		v.floats = append(v.floats, float64(c.f32[c.next]))
	case parquetgo.Double:
		v.floats = append(v.floats, c.f64[c.next])
	case parquetgo.FixedLenByteArray:
		c.plain(v, c.bytes[c.next*c.fixed:(c.next+1)*c.fixed])
	default:
		c.plain(v, c.bytes[c.offsets[c.next]:c.offsets[c.next+1]])
	}
	return nil
}

// plain adds a string to v as itself, leaving dictionary form if v was in it.
func (c *pageCursor) plain(v *vector, s []byte) {
	if v.mode == modeDict {
		v.expand()
	}
	v.mode = modePlain
	v.data = append(v.data, s...)
	v.offs = append(v.offs, uint32(len(v.data))) //nolint:gosec // Bounded by a batch's size.
}

func (c *pageCursor) appendDictValue(v *vector, ix int32) {
	d := c.dict
	switch c.meta.kind { //nolint:exhaustive // Only the kinds newBatchDecoder accepts.
	case parquetgo.Boolean:
		v.bools = append(v.bools, d.bools[ix])
	case parquetgo.Int32, parquetgo.Int64:
		v.ints = append(v.ints, d.ints[ix])
	case parquetgo.Float, parquetgo.Double:
		v.floats = append(v.floats, d.floats[ix])
	default:
		if v.mode == modeUndecided {
			v.mode, v.dict = modeDict, d
		}
		if v.mode == modeDict && v.dict != d {
			v.expand()
		}
		if v.mode == modeDict {
			v.idx = append(v.idx, ix)
			return
		}
		v.data = append(v.data, d.data[d.offs[ix]:d.offs[ix+1]]...)
		v.offs = append(v.offs, uint32(len(v.data))) //nolint:gosec // Bounded by a batch's size.
	}
}

// expand turns a dictionary-form vector into plain strings, for a batch that mixes dictionaries or
// falls back to plain pages part way through.
func (v *vector) expand() {
	v.data, v.offs = v.data[:0], append(v.offs[:0], 0)
	for r, e := range v.idx {
		if v.valid[r] {
			v.data = append(v.data, v.dict.data[v.dict.offs[e]:v.dict.offs[e+1]]...)
		}
		v.offs = append(v.offs, uint32(len(v.data))) //nolint:gosec // Bounded by a batch's size.
	}
	v.idx, v.dict, v.mode = v.idx[:0], nil, modePlain
}

// bitsPerByte is how many booleans a packed byte holds.
const bitsPerByte = 8
