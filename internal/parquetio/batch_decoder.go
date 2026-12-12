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

// errCorruptIndex reports a dictionary index outside its dictionary.
var errCorruptIndex = errors.New("parquet: dictionary index out of range")

// batchDecoder reads a row group's columns side by side, one batch of rows at a time, so only a
// batch and one page per column are held rather than the whole row group. It implements
// formatio.SplittableBatchDecoder.
type batchDecoder struct {
	s       *sharedState
	cols    []record.Column
	cursors []pageCursor
	vecs    []vector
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
	return newBatchDecoderFor(s, cols), nil
}

func newBatchDecoderFor(s *sharedState, cols []record.Column) *batchDecoder {
	return &batchDecoder{
		s: s, cols: cols, cursors: make([]pageCursor, len(cols)), vecs: make([]vector, len(cols)),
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
		decoders = append(decoders, newBatchDecoderFor(d.s, append([]record.Column(nil), d.cols...)))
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
			v := &d.vecs[i]
			v.reset()
			if err := d.cursors[i].read(v, rows); err != nil {
				return 0, fmt.Errorf("column %q: %w", d.cols[i].Name, err)
			}
			batch.Columns[i] = v.column(d.cols[i])
		}
		batch.Rows = rows
		if err := fn(batch); err != nil {
			return 0, err
		}
		done += rows
	}
	return int64(total), nil
}

func (d *batchDecoder) closeCursors() {
	for i := range d.cursors {
		d.cursors[i].close()
	}
}
