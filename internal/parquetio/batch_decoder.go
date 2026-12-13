package parquetio

import (
	"context"
	"errors"
	"fmt"
	"io"

	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"

	"github.com/AlexAslan/streamio/internal/formatio"
	"github.com/AlexAslan/streamio/internal/options"
	"github.com/AlexAslan/streamio/record"
)

// defaultBatchRows is how many rows a batch holds when the configuration does not say.
const defaultBatchRows = 1000

// errMapMismatch reports a map whose key and value columns disagree about how many entries it has.
var errMapMismatch = errors.New("parquet: map keys and values differ in number")

// errCorruptIndex reports a dictionary index outside its dictionary.
var errCorruptIndex = errors.New("parquet: dictionary index out of range")

// outColumn is one output column and the leaves it is read from.
type outColumn struct {
	col record.Column
	// leaf is the column's leaf, or a map's key leaf.
	leaf int
	// isMap says the column is a map, whose values are in valueLeaf and whose layout is plan.
	isMap     bool
	valueLeaf int
	plan      mapPlan
}

// batchDecoder reads a row group's columns side by side, one batch of rows at a time, so only a
// batch and one page per column are held rather than the whole row group. It implements
// formatio.SplittableBatchDecoder.
type batchDecoder struct {
	s       *sharedState
	cols    []outColumn
	cursors []pageCursor
	vecs    []vector
	maps    []mapState
}

// NewBatchDecoder opens src for reading as column batches. It returns formatio.ErrNotColumnar for a
// file with nested columns other than string maps, repeated columns or unsupported types, which
// have to be read as records.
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
	var cols, maps []outColumn
	mapLeaves := map[string]int{}

	for i, path := range s.leafPaths {
		if s.chunkIndex[i] < 0 {
			return nil, formatio.ErrNotColumnar
		}

		if isMapLeaf(path) {
			idx, ok := mapLeaves[path[0]]
			if !ok {
				idx = len(maps)
				mapLeaves[path[0]] = idx
				maps = append(maps, outColumn{
					isMap: true, leaf: -1, valueLeaf: -1, col: record.Column{Name: path[0], Kind: record.KindMap},
				})
			}
			switch path[2] {
			case mapKeyLeaf:
				maps[idx].leaf = i
			case mapValueLeaf:
				maps[idx].valueLeaf = i
			default:
				return nil, formatio.ErrNotColumnar
			}
			continue
		}

		col, err := s.scalarColumn(i, path)
		if err != nil {
			return nil, err
		}
		cols = append(cols, col)
	}

	// Maps come after the other columns, as they do in a decoded record.
	for _, m := range maps {
		if m.leaf < 0 || m.valueLeaf < 0 {
			return nil, formatio.ErrNotColumnar
		}
		plan, err := s.planMap(m.leaf, m.valueLeaf)
		if err != nil {
			return nil, err
		}
		m.plan = plan
		cols = append(cols, m)
	}
	return newBatchDecoderFor(s, cols), nil
}

// scalarColumn is the output column for leaf i, a flat column of a type the column path reads.
func (s *sharedState) scalarColumn(i int, path []string) (outColumn, error) {
	meta := s.columnMeta[i]
	if len(path) != 1 || meta.repeated {
		return outColumn{}, formatio.ErrNotColumnar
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
		return outColumn{}, formatio.ErrNotColumnar
	}
	return outColumn{col: col, leaf: i, valueLeaf: -1}, nil
}

func newBatchDecoderFor(s *sharedState, cols []outColumn) *batchDecoder {
	return &batchDecoder{
		s: s, cols: cols, cursors: make([]pageCursor, len(s.leafPaths)), vecs: make([]vector, len(s.leafPaths)),
		maps: make([]mapState, len(cols)),
	}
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
		decoders = append(decoders, newBatchDecoderFor(d.s, d.cols))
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
		d.cursors[i].open(chunks[chunkIdx], d.s.columnMeta[i])
	}
	defer d.closeCursors()

	size := d.s.batchSize
	if size <= 0 {
		size = defaultBatchRows
	}
	total := int(rowGroup.NumRows())
	batch := record.Batch{Columns: make([]record.Column, len(d.cols))}
	for done := 0; done < total; {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		rows := min(size, total-done)
		for i := range d.cols {
			col, err := d.readColumn(i, rows)
			if err != nil {
				return 0, fmt.Errorf("column %q: %w", d.cols[i].col.Name, err)
			}
			batch.Columns[i] = col
		}
		batch.Rows = rows
		if err := fn(batch); err != nil {
			return 0, err
		}
		done += rows
	}
	return int64(total), nil
}

// readColumn reads the next rows of output column i.
func (d *batchDecoder) readColumn(i, rows int) (record.Column, error) {
	bc := &d.cols[i]
	v := &d.vecs[bc.leaf]
	v.reset()
	if !bc.isMap {
		if err := d.cursors[bc.leaf].read(v, rows); err != nil {
			return record.Column{}, err
		}
		return v.column(bc.col), nil
	}

	st := &d.maps[i]
	st.rows.reset()
	st.scratch.reset()
	vv := &d.vecs[bc.valueLeaf]
	vv.reset()
	if err := d.cursors[bc.leaf].readMapRows(rows, v, &st.rows, bc.plan); err != nil {
		return record.Column{}, fmt.Errorf("keys: %w", err)
	}
	if err := d.cursors[bc.valueLeaf].readMapRows(rows, vv, &st.scratch, bc.plan); err != nil {
		return record.Column{}, fmt.Errorf("values: %w", err)
	}
	if len(v.valid) != len(vv.valid) {
		return record.Column{}, fmt.Errorf("%w: %d keys but %d values", errMapMismatch, len(v.valid), len(vv.valid))
	}

	st.keys = v.column(record.Column{Name: "key", Kind: record.KindBytes})
	st.values = vv.column(record.Column{Name: "value", Kind: record.KindBytes})
	col := bc.col
	col.EntryOffsets, col.Keys, col.Values = st.rows.offs, &st.keys, &st.values
	if st.rows.hasNull {
		col.Valid = st.rows.present
	}
	return col, nil
}

func (d *batchDecoder) closeCursors() {
	for i := range d.cursors {
		d.cursors[i].close()
	}
}
