package pool

import (
	"context"
	"errors"
	"io"

	"golang.org/x/sync/errgroup"

	"github.com/AlexAslan/streamio/internal/formatio"
)

// RunColumns reads dec column by column on up to workers goroutines, each feeding its own sink.
func RunColumns(
	ctx context.Context,
	workers int,
	dec formatio.ColumnDecoder,
	newSink func() (formatio.ColumnSink, error),
) error {
	decoders := []formatio.ColumnDecoder{dec}
	if splittable, ok := dec.(formatio.SplittableColumnDecoder); ok && workers > 1 {
		if split := splittable.Split(workers); len(split) > 0 {
			decoders = split
		}
	}

	// Every sink exists before any work starts, so a construction failure is reported up front and
	// each sink can tell how many workers there are.
	sinks := make([]formatio.ColumnSink, len(decoders))
	for i := range sinks {
		sink, err := newSink()
		if err != nil {
			return err
		}
		sinks[i] = sink
	}

	g, ctx := errgroup.WithContext(ctx)
	for i, d := range decoders {
		g.Go(func() error {
			for {
				rows, err := d.NextUnit(ctx, sinks[i].ConsumeColumn)
				if errors.Is(err, io.EOF) {
					return nil
				}
				if err != nil {
					return err
				}
				sinks[i].CountRows(rows)
			}
		})
	}
	err := g.Wait()

	for _, d := range decoders[1:] {
		_ = d.Close()
	}
	return err
}

// RunBatches reads dec as column batches on up to workers goroutines, each feeding its own sink.
func RunBatches(
	ctx context.Context,
	workers int,
	dec formatio.BatchDecoder,
	newSink func() (formatio.BatchSink, error),
) error {
	decoders := []formatio.BatchDecoder{dec}
	if splittable, ok := dec.(formatio.SplittableBatchDecoder); ok && workers > 1 {
		if split := splittable.Split(workers); len(split) > 0 {
			decoders = split
		}
	}

	sinks := make([]formatio.BatchSink, len(decoders))
	for i := range sinks {
		sink, err := newSink()
		if err != nil {
			return err
		}
		sinks[i] = sink
	}

	g, ctx := errgroup.WithContext(ctx)
	for i, d := range decoders {
		g.Go(func() error {
			for {
				_, err := d.NextUnit(ctx, sinks[i].ConsumeBatch)
				if errors.Is(err, io.EOF) {
					return nil
				}
				if err != nil {
					return err
				}
			}
		})
	}
	err := g.Wait()

	for _, d := range decoders[1:] {
		_ = d.Close()
	}
	return err
}
