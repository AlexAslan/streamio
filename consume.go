package streamio

import (
	"context"
	"os"

	"github.com/AlexAslan/streamio/internal/formatio"
	"github.com/AlexAslan/streamio/internal/options"
	"github.com/AlexAslan/streamio/internal/pool"
	"github.com/AlexAslan/streamio/record"
)

// ConsumeFile reads the file at path and hands its decoded records to consumers, without producing
// any output.
//
// newConsumer is called once per decode worker, so each consumer may aggregate without locking and
// the caller merges them afterwards. The input goes through the same detection, decompression,
// filters and transforms as ProcessFile; the batches a consumer sees are what an encoder would
// have been given.
func ConsumeFile(
	ctx context.Context,
	path string,
	newConsumer func() (RecordConsumer, error),
	opts ...Option,
) (Result, error) {
	f, err := os.Open(path)
	if err != nil {
		return Result{}, err
	}
	defer f.Close()

	stat, err := f.Stat()
	if err != nil {
		return Result{}, err
	}
	return ConsumeReaderAt(ctx, Source{Reader: f, Size: stat.Size(), Name: path}, newConsumer, opts...)
}

// ConsumeReaderAt does what ConsumeFile does for any sized, randomly-addressable source.
//
// The records a consumer receives alias decoder buffers and are reused after Consume returns; see
// the record package for the lifetime rule.
func ConsumeReaderAt(
	ctx context.Context,
	src Source,
	newConsumer func() (RecordConsumer, error),
	opts ...Option,
) (Result, error) {
	cfg := options.New(opts...)
	if cfg.OptionErr != nil {
		return Result{}, cfg.OptionErr
	}

	// Resolves compression and format from the contents, exactly as ProcessReaderAt does.
	src, release, err := openInput(ctx, src, &cfg)
	if err != nil {
		return Result{}, err
	}
	defer func() { _ = release() }()

	return consumeOpened(ctx, cfg, src, newConsumer)
}

// consumeOpened feeds the records of src, whose compression and format are already resolved in cfg,
// to consumers.
func consumeOpened(
	ctx context.Context,
	cfg options.Config,
	src Source,
	newConsumer func() (RecordConsumer, error),
) (Result, error) {
	support, ok := formatSupportFor(cfg.InputFormat)
	if !ok || support.newRecordDecoder == nil {
		return Result{}, errNoRecordDecoder(cfg.InputFormat)
	}
	dec, err := support.newRecordDecoder(cfg, src)
	if err != nil {
		return Result{}, err
	}
	defer dec.Close()

	newEncoder := func() (formatio.RecordEncoder, error) {
		c, cerr := newConsumer()
		if cerr != nil {
			return nil, cerr
		}
		return consumerEncoder{c: c}, nil
	}
	discard := func(context.Context, []byte) error { return nil }

	return pool.RunRecords(ctx, cfg, dec, newEncoder, cfg.Transformer, discard)
}

// consumerEncoder adapts a RecordConsumer to the pool's RecordEncoder seam: it renders no document,
// so nothing is dispatched.
type consumerEncoder struct {
	c RecordConsumer
}

func (e consumerEncoder) EncodeBatch(batch []record.Record) ([][]byte, error) {
	return nil, e.c.Consume(batch)
}

// ErrNotColumnar is returned by ConsumeColumns when the input cannot be read column by column, so
// the caller should read it as records with ConsumeFile instead.
var ErrNotColumnar = formatio.ErrNotColumnar

// ConsumeColumns reads the file at path and hands its rows to consumers as batches of typed column
// vectors, without building a record per row.
//
// newConsumer is called once per decode worker. Only inputs that can be read column by column work,
// and only without filters or transforms, which act on records: anything else returns
// ErrNotColumnar before a row is read, so the caller can fall back to ConsumeFile. See the record
// package for what a batch's lifetime allows.
func ConsumeColumns(
	ctx context.Context,
	path string,
	newConsumer func() (ColumnConsumer, error),
	opts ...Option,
) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()

	stat, err := f.Stat()
	if err != nil {
		return err
	}
	return ConsumeColumnsReaderAt(ctx, Source{Reader: f, Size: stat.Size(), Name: path}, newConsumer, opts...)
}

// ConsumeColumnsReaderAt does what ConsumeColumns does for any sized, randomly-addressable source.
func ConsumeColumnsReaderAt(
	ctx context.Context,
	src Source,
	newConsumer func() (ColumnConsumer, error),
	opts ...Option,
) error {
	cfg := options.New(opts...)
	if cfg.OptionErr != nil {
		return cfg.OptionErr
	}

	src, release, err := openInput(ctx, src, &cfg)
	if err != nil {
		return err
	}
	defer func() { _ = release() }()

	support, ok := formatSupportFor(cfg.InputFormat)
	if cfg.NeedsRecords() || !ok || support.newBatchDecoder == nil {
		return ErrNotColumnar
	}
	dec, err := support.newBatchDecoder(cfg, src)
	if err != nil {
		return err
	}
	defer dec.Close()

	newSink := func() (formatio.BatchSink, error) {
		c, cerr := newConsumer()
		if cerr != nil {
			return nil, cerr
		}
		return c, nil
	}
	return pool.RunBatches(ctx, cfg.Run.Workers, dec, newSink)
}
