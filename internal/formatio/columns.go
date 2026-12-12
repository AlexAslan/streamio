package formatio

import (
	"context"
	"errors"

	"github.com/AlexAslan/streamio/record"
)

// ErrNotColumnar is returned when an input can't be read column by column, so the caller should
// read it as records instead.
var ErrNotColumnar = errors.New("formatio: input cannot be read column by column")

// Renderer turns one counted key back into the text a record's value would have rendered as.
type Renderer interface {
	// AppendKey appends the text for key, which is 8 little-endian bytes for a fixed-width value or
	// the value's own bytes otherwise.
	AppendKey(dst, key []byte) []byte
}

// Column is one column's values over a run of rows, as typed vectors instead of records.
//
// A fixed-width value is carried in Fixed as its raw 64-bit pattern, and a byte string in Data with
// Offsets (one more offset than values). Only one of the two is set. With Weights set, the vectors
// hold distinct keys and Weights their counts, which is how a dictionary-encoded page is passed on
// without expanding it. Everything aliases the decoder's buffers and is valid only until the
// callback that received it returns.
type Column struct {
	Name    string
	Render  Renderer
	Fixed   []uint64
	Data    []byte
	Offsets []uint32
	Weights []int64
	// Rows is how many rows the run covers, and Nulls how many of them have no value.
	Rows  int
	Nulls int
}

// ColumnSink receives a column decoder's output.
type ColumnSink interface {
	// ConsumeColumn takes one column's values for a run of rows.
	ConsumeColumn(col Column) error
	// CountRows adds n to the number of rows read, once per unit of work.
	CountRows(n int64)
}

// ColumnDecoder reads a file column by column, one unit of work (a row group, say) at a time.
type ColumnDecoder interface {
	// NextUnit claims the next unit of this decoder's share and calls fn with each of its columns,
	// returning the unit's row count, or io.EOF once nothing is left.
	NextUnit(ctx context.Context, fn func(Column) error) (rows int64, err error)
	// Close releases what the decoder holds.
	Close() error
}

// SplittableColumnDecoder is a ColumnDecoder that can hand out several decoders over the same
// input, dividing its units of work between them.
type SplittableColumnDecoder interface {
	ColumnDecoder
	// Split returns up to limit decoders, this one first.
	Split(limit int) []ColumnDecoder
}

// BatchSink receives a batch decoder's output.
type BatchSink interface {
	// ConsumeBatch takes a run of rows stored column by column.
	ConsumeBatch(batch record.Batch) error
}

// BatchDecoder reads a file as row-aligned batches of typed column vectors, one unit of work (a
// row group, say) at a time.
type BatchDecoder interface {
	// NextUnit claims the next unit of this decoder's share and calls fn with each batch of its
	// rows, returning the unit's row count, or io.EOF once nothing is left.
	NextUnit(ctx context.Context, fn func(record.Batch) error) (rows int64, err error)
	// Close releases what the decoder holds.
	Close() error
}

// SplittableBatchDecoder is a BatchDecoder that can hand out several decoders over the same input,
// dividing its units of work between them.
type SplittableBatchDecoder interface {
	BatchDecoder
	// Split returns up to limit decoders, this one first.
	Split(limit int) []BatchDecoder
}
