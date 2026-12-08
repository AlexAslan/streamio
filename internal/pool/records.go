package pool

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/AlexAslan/streamio/internal/formatio"
	"github.com/AlexAslan/streamio/internal/options"
	"github.com/AlexAslan/streamio/record"
)

// RunRecords runs the pool over the generic cross-format path: decode the input into canonical
// records and encode each batch in the requested output format, using the same fan-out/fan-in
// skeleton RunRaw uses.
//
// Decode workers come from dec (split across up to cfg.Run.Workers when it supports that, one
// otherwise), each paired with its own encoder from newEncoder since an encoder holds scratch and
// isn't safe for concurrent use. dec is not closed here — the caller that built it owns it.
func RunRecords(
	ctx context.Context,
	cfg options.Config,
	dec formatio.RecordDecoder,
	newEncoder func() (formatio.RecordEncoder, error),
	transformer options.Transformer,
	sink options.DocumentHandler,
) (options.Result, error) {
	// Built up front rather than inside each goroutine so a construction failure is reported
	// before any work starts, instead of racing the other workers to the errgroup.
	firstEnc, err := newEncoder()
	if err != nil {
		return options.Result{}, err
	}

	// A FinalizableRecordEncoder accumulates state across every batch in order (an open writer, a
	// derived schema), so it needs both a single decode worker and a single dispatch worker: run's
	// dispatch loop count comes from cfg.Workers directly, so without capping cfg.Workers itself,
	// several dispatch goroutines could still pull from the shared channel and call sink out of
	// order even with one decode worker producing batches in the right order to begin with.
	// Every other encoder has no such ordering requirement and is free to use cfg.Workers as given.
	if _, ok := firstEnc.(formatio.FinalizableRecordEncoder); ok {
		cfg.Run.Workers = 1
	}
	decoders := splitDecoders(dec, cfg.Run.Workers)

	// One tracker shared by every worker, so cfg.MaxRowErrors means the same thing regardless of
	// how many decode workers are actually running — see formatio.RowErrorTracker's doc.
	rowErrors := formatio.NewRowErrorTracker(cfg.MaxRowErrors)

	workers := make([]*recordWorker, len(decoders))
	workers[0], err = newRecordWorker(cfg, decoders[0], firstEnc, transformer, rowErrors)
	if err != nil {
		return options.Result{}, err
	}
	for i := 1; i < len(decoders); i++ {
		enc, encErr := newEncoder()
		if encErr != nil {
			return options.Result{}, encErr
		}
		workers[i], err = newRecordWorker(cfg, decoders[i], enc, transformer, rowErrors)
		if err != nil {
			return options.Result{}, err
		}
	}

	res, err := run(ctx, cfg, len(workers),
		func(ctx context.Context, worker int, out chan<- [][]byte, stats *DecodeStats) error {
			return workers[worker].decode(ctx, out, stats)
		}, sink)

	// Filters that keep counters report them once the workers are done.
	for _, w := range workers {
		for _, f := range w.filters {
			if m, ok := f.(options.MissCounter); ok {
				res.Stats.PredicateMisses += m.Misses()
			}
			if m, ok := f.(options.MissingKeyCounter); ok {
				res.Stats.RowsMissingKey += m.MissingKeys()
			}
		}
	}
	if res.Stats.RowsRead > 0 {
		res.Stats.UnseenColumns = unseenColumns(workers)
	}
	return res, err
}

// unseenColumns returns the columns any worker's filters compare that no worker saw in any record.
func unseenColumns(workers []*recordWorker) []string {
	referenced := make(map[string]bool)
	for _, w := range workers {
		for _, f := range w.filters {
			cu, ok := f.(options.ColumnUser)
			if !ok {
				continue
			}
			names, found := cu.Columns()
			for i, name := range names {
				referenced[name] = referenced[name] || found[i]
			}
		}
	}

	var unseen []string
	for name, seen := range referenced {
		if !seen {
			unseen = append(unseen, name)
		}
	}
	slices.Sort(unseen)
	return unseen
}

// splitDecoders asks dec for up to limit decoders over the same input, falling back to driving dec
// alone (always correct, just serial) when it can't be split.
func splitDecoders(dec formatio.RecordDecoder, limit int) []formatio.RecordDecoder {
	splittable, ok := dec.(formatio.SplittableRecordDecoder)
	if !ok || limit <= 1 {
		return []formatio.RecordDecoder{dec}
	}

	decoders := splittable.Split(limit)
	if len(decoders) == 0 {
		return []formatio.RecordDecoder{dec}
	}
	return decoders
}

// recordWorker is one decode worker's decoder, encoder, and scratch. Only rowErrors is shared with
// other workers — see formatio.RowErrorTracker.
type recordWorker struct {
	dec            formatio.RecordDecoder
	batchStarter   formatio.BatchStarter // dec's BatchStarter, nil when it has none.
	enc            formatio.RecordEncoder
	transformer    options.Transformer
	rowErrors      *formatio.RowErrorTracker
	onRowErrorSkip func(error)

	// filters and transforms are this worker's own instances of the configured stages, built from
	// their factories so each carries its own scratch.
	filters    []options.RowFilter
	transforms []options.RecordTransform
	// arena backs the values transforms write, reset at the start of every batch.
	arena record.Arena

	// batch is the caller-owned batch the decoder refills, per formatio.RecordDecoder's contract.
	// Its length is also the most rows a single encoded document can cover, for an encoder that
	// renders a whole batch as one.
	batch []record.Record
}

// newRecordWorker pairs one decoder with one encoder, builds this worker's own filter and
// transform instances, and sizes their shared batch. rowErrors is shared across every worker
// RunRecords creates for the same run.
func newRecordWorker(
	cfg options.Config,
	dec formatio.RecordDecoder,
	enc formatio.RecordEncoder,
	transformer options.Transformer,
	rowErrors *formatio.RowErrorTracker,
) (*recordWorker, error) {
	w := &recordWorker{
		dec:            dec,
		enc:            enc,
		transformer:    transformer,
		rowErrors:      rowErrors,
		onRowErrorSkip: cfg.OnRowErrorSkip,
		batch:          make([]record.Record, cfg.Run.BatchSize),
	}

	w.batchStarter, _ = dec.(formatio.BatchStarter)

	for _, newFilter := range cfg.RowFilters {
		f, err := newFilter()
		if err != nil {
			return nil, fmt.Errorf("building row filter: %w", err)
		}
		w.filters = append(w.filters, f)
	}
	for _, newTransform := range cfg.RecordTransforms {
		t, err := newTransform()
		if err != nil {
			return nil, fmt.Errorf("building record transform: %w", err)
		}
		w.transforms = append(w.transforms, t)
	}
	return w, nil
}

// decode pulls and encodes batches until the decoder is exhausted or ctx is cancelled, sending
// each batch's documents to out.
func (w *recordWorker) decode(ctx context.Context, out chan<- [][]byte, stats *DecodeStats) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		// Decode and encode are timed as one span: ReadDuration means the time spent turning input
		// into documents, which on this path is both halves.
		readStart := time.Now()
		n, decErr := w.decodeBatch(ctx, stats)
		kept, transformErr := w.stageBatch(n, stats)
		var docs [][]byte
		var encErr error
		if transformErr == nil {
			docs, encErr = w.encodeBatch(kept)
		}
		stats.ReadNs.Add(int64(time.Since(readStart)))

		if transformErr != nil {
			return transformErr
		}
		if encErr != nil {
			return encErr
		}

		// Count rows explicitly rather than letting the pool count dispatched items. The two agree
		// only when the encoder happens to return exactly one document per record; a whole-batch
		// encoder returns one item for n rows, and Stats.RowsRead means rows either way.
		stats.Records.Add(int64(n))

		if len(docs) > 0 {
			select {
			case out <- docs:
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		switch {
		case errors.Is(decErr, io.EOF):
			return w.finalize(ctx, out)
		case decErr != nil:
			return decErr
		}
	}
}

// decodeBatch fills w.batch, retrying past a row-content error the decoder wrapped as a
// *formatio.RowError — the decoder's own contract for wrapping one guarantees it still leaves the
// decoder positioned to resume at the next row, so calling DecodeNext again picks up right after
// the dropped one. w.rowErrors decides whether that skip stays under cfg.MaxRowErrors; once it
// doesn't, decodeBatch returns a *options.TooManyRowErrorsError instead of continuing. Any other
// error (io.EOF, a cancelled context, or a plain unwrapped error from a decoder that never
// distinguishes row content from I/O failures, e.g. Parquet) returns immediately, exactly as
// streamio behaved before this option existed.
func (w *recordWorker) decodeBatch(ctx context.Context, stats *DecodeStats) (int, error) {
	if w.batchStarter != nil {
		w.batchStarter.BeginBatch()
	}

	filled := 0
	for filled < len(w.batch) {
		n, err := w.dec.DecodeNext(ctx, w.batch[filled:])
		filled += n

		if err == nil {
			return filled, nil
		}
		var rowErr *formatio.RowError
		if !errors.As(err, &rowErr) {
			return filled, err
		}

		stats.RowsSkipped.Add(1)
		if w.onRowErrorSkip != nil {
			w.onRowErrorSkip(err)
		}
		if ok := w.rowErrors.Record(err); !ok {
			return filled, &options.TooManyRowErrorsError{
				Errors: w.rowErrors.Errors(),
				Limit:  w.rowErrors.Limit(),
			}
		}
	}
	return filled, nil
}

// finalize dispatches the trailing bytes from the worker's encoder, if it implements
// FinalizableRecordEncoder; a no-op otherwise.
func (w *recordWorker) finalize(ctx context.Context, out chan<- [][]byte) error {
	fin, ok := w.enc.(formatio.FinalizableRecordEncoder)
	if !ok {
		return nil
	}

	doc, err := fin.Finalize()
	if err != nil {
		return err
	}
	if len(doc) == 0 {
		return nil
	}

	select {
	case out <- [][]byte{doc}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// stageBatch runs the configured stages over the first n records the decoder filled — row filters
// first, then record transforms, then the declarative rename/drop rules — and returns how many
// records remain. Rejected records are compacted out by swapping, so every record's reusable
// buffers stay in the batch for the decoder's next fill.
func (w *recordWorker) stageBatch(n int, stats *DecodeStats) (int, error) {
	// The previous batch has been encoded by now, so its transform output can be released.
	w.arena.Reset()
	if n == 0 {
		return 0, nil
	}

	kept := n
	if len(w.filters) > 0 {
		var err error
		kept, err = w.filterBatch(n)
		if err != nil {
			return 0, err
		}
		stats.RowsFiltered.Add(int64(n - kept))
	}

	for i := range w.batch[:kept] {
		rec := w.batch[i]
		for _, t := range w.transforms {
			var err error
			rec, err = t.Apply(rec, &w.arena)
			if err != nil {
				return 0, err
			}
		}
		if w.transformer != nil {
			var err error
			rec, err = w.transformer.Transform(rec)
			if err != nil {
				return 0, err
			}
		}
		w.batch[i] = rec
	}
	return kept, nil
}

// filterBatch drops every record any filter rejects from the first n, keeping the survivors in
// order at the front of the batch, and returns how many survived.
func (w *recordWorker) filterBatch(n int) (int, error) {
	kept := 0
	for i := range w.batch[:n] {
		keep := true
		for _, f := range w.filters {
			ok, err := f.Keep(w.batch[i])
			if err != nil {
				return 0, err
			}
			if !ok {
				keep = false
				break
			}
		}
		if keep {
			w.batch[kept], w.batch[i] = w.batch[i], w.batch[kept]
			kept++
		}
	}
	return kept, nil
}

// encodeBatch hands the first n records the decoder filled to the encoder, as however many
// documents it renders them as.
func (w *recordWorker) encodeBatch(n int) ([][]byte, error) {
	if n == 0 {
		return nil, nil
	}
	return w.enc.EncodeBatch(w.batch[:n])
}
