package streamio

import (
	"context"
	"errors"
	"io"
	"os"
	"sync/atomic"
	"time"

	"github.com/AlexAslan/streamio/internal/formatio"
	"github.com/AlexAslan/streamio/internal/options"
	"github.com/AlexAslan/streamio/internal/pool"
	"github.com/AlexAslan/streamio/internal/profile"
)

// ValueCount is one value and how many records held it.
type ValueCount struct {
	// Value is the value rendered as text, the way the converters render it.
	Value string `json:"value"`
	// Count is how many records held the value; an estimate when MaxError is non-zero.
	Count int64 `json:"count"`
	// MaxError bounds how far Count may be from the true count. It is zero unless the attribute
	// exceeded WithProfileMaxDistinct.
	MaxError int64 `json:"max_error,omitempty"`
	// Pct is Count as a percentage (0–100) of all records.
	Pct float64 `json:"pct"`
}

// ColumnStats summarizes one attribute of a profiled file.
type ColumnStats struct {
	// Name is the attribute path; nested map entries are dotted.
	Name string `json:"name"`
	// TopValues are the most frequent non-empty values, most frequent first.
	TopValues []ValueCount `json:"top_values"`
	// NonEmpty counts the records where the attribute is present and neither null nor empty.
	NonEmpty int64 `json:"non_empty"`
	// Pct is NonEmpty as a percentage (0–100) of all records.
	Pct float64 `json:"pct"`
	// Distinct is how many distinct non-empty values were counted.
	Distinct int64 `json:"distinct"`
	// DistinctExact is false once the attribute exceeded WithProfileMaxDistinct, making Distinct a
	// lower bound and the TopValues counts estimates (see ValueCount.MaxError).
	DistinctExact bool `json:"distinct_exact"`
}

// Profile is the result of ProfileFile.
//
//nolint:govet // Fields are grouped by meaning, with their docs, rather than packed by size.
type Profile struct {
	// Columns lists every attribute in first-seen order.
	Columns []ColumnStats `json:"columns"`
	// Records is the number of records read.
	Records int64 `json:"records"`
	// RowsSkipped is how many rows WithMaxRowErrors allowed to be skipped; they are not in Records.
	RowsSkipped int64 `json:"rows_skipped"`
	// PredicateMisses is how many WithWhere comparisons found a value of the wrong type for their
	// literal and did not match.
	PredicateMisses int64 `json:"predicate_misses,omitempty"`
	// UnseenColumns lists the columns a WithWhere expression compares that no record had, which is
	// usually a mistyped name.
	UnseenColumns []string `json:"unseen_columns,omitempty"`
	// ColumnsTruncated is true when the file had more distinct attribute paths than are tracked.
	ColumnsTruncated bool `json:"columns_truncated"`
}

// ProfileFile reads the file at path and summarizes it: the record count, how often each attribute
// is non-empty, and its most frequent values.
//
// An attribute is empty when it is missing, null, a zero-length string, or an empty list; whitespace
// is not empty. Nested entries are named by dotted path, and an attribute repeated within one
// record counts once, from its first occurrence. A value counts under the text it renders as, so
// the number 1 and the string "1" are one value, and a list counts under the single value "[list]".
//
// Up to WithProfileMaxDistinct values per attribute are tracked exactly (shared across the decode
// workers, each tracking at least 10,000), then it falls back to approximate heavy-hitter counting; non-empty counts stay exact either way. Columns are
// reported in first-seen order, which for NDJSON whose keys differ between records can vary with
// the worker count.
func ProfileFile(ctx context.Context, path string, opts ...Option) (Profile, error) {
	f, err := os.Open(path)
	if err != nil {
		return Profile{}, err
	}
	defer f.Close()

	stat, err := f.Stat()
	if err != nil {
		return Profile{}, err
	}
	return ProfileReaderAt(ctx, Source{Reader: f, Size: stat.Size(), Name: path}, opts...)
}

// ProfileReaderAt summarizes src the same way ProfileFile does for an on-disk file.
//
// Every input goes through the same canonical-record path ProcessFile uses, so equal data gives an
// equal profile whichever format or compression it arrives in. See ProfileFile for what counts as
// empty and how attributes are named.
func ProfileReaderAt(ctx context.Context, src Source, opts ...Option) (Profile, error) {
	cfg := options.New(opts...)
	if cfg.OptionErr != nil {
		return Profile{}, cfg.OptionErr
	}

	// Naming columns lets a Parquet input skip reading the others. A filter or transform may need a
	// column that was not named, so any of them keeps every column.
	if len(cfg.Profile.Columns) > 0 && !cfg.NeedsRecords() {
		cfg.Parquet.Columns = cfg.Profile.Columns
	}

	set := profile.NewSet(profile.Config{
		Columns:     cfg.Profile.Columns,
		TopN:        cfg.Profile.TopN,
		MaxDistinct: cfg.Profile.MaxDistinct,
	})
	newCollector := func() (RecordConsumer, error) { return set.NewCollector() }

	stopProgress := func() {}
	if report := cfg.Profile.Progress; report != nil {
		counted := &countingReaderAt{r: src.Reader}
		src.Reader = counted
		stopProgress = reportProgress(report, counted, src.Size, set)
	}

	stats, err := profileInput(ctx, src, cfg, set, newCollector)
	stopProgress()
	if err != nil {
		return Profile{}, err
	}

	merged := set.Merge()
	out := Profile{
		Records:          merged.Records,
		RowsSkipped:      stats.RowsSkipped,
		PredicateMisses:  stats.PredicateMisses,
		UnseenColumns:    stats.UnseenColumns,
		ColumnsTruncated: merged.ColumnsTruncated,
		Columns:          make([]ColumnStats, 0, len(merged.Columns)),
	}
	for _, c := range merged.Columns {
		cs := ColumnStats{
			Name:          c.Name,
			NonEmpty:      c.NonEmpty,
			Pct:           c.Pct,
			Distinct:      c.Distinct,
			DistinctExact: c.DistinctExact,
			TopValues:     make([]ValueCount, 0, len(c.TopValues)),
		}
		for _, v := range c.TopValues {
			cs.TopValues = append(cs.TopValues, ValueCount(v))
		}
		out.Columns = append(out.Columns, cs)
	}
	return out, nil
}

// progressInterval is how often a profile reports its progress.
const progressInterval = 500 * time.Millisecond

// countingReaderAt counts the bytes read through it.
type countingReaderAt struct {
	r    io.ReaderAt
	read atomic.Int64
}

func (c *countingReaderAt) ReadAt(p []byte, off int64) (int, error) {
	n, err := c.r.ReadAt(p, off)
	c.read.Add(int64(n))
	return n, err
}

// reportProgress calls report on a ticker until the returned stop function is called, which makes
// one last report and waits for the goroutine to finish.
func reportProgress(report func(bytesRead, totalBytes, records int64), c *countingReaderAt, total int64, set *profile.Set) func() {
	done := make(chan struct{})
	finished := make(chan struct{})
	call := func() {
		// Parquet re-reads its footer and index, so the count can pass the size.
		report(min(c.read.Load(), total), total, set.Records())
	}

	go func() {
		defer close(finished)
		ticker := time.NewTicker(progressInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				call()
			case <-done:
				call()
				return
			}
		}
	}()

	return func() {
		close(done)
		<-finished
	}
}

// profileInput counts src into set. It reads the input column by column when its format can and
// nothing needs records, which skips building a record per row, and as records otherwise.
func profileInput(
	ctx context.Context,
	src Source,
	cfg options.Config,
	set *profile.Set,
	newCollector func() (RecordConsumer, error),
) (options.Stats, error) {
	src, release, err := openInput(ctx, src, &cfg)
	if err != nil {
		return options.Stats{}, err
	}
	defer func() { _ = release() }()

	if !cfg.NeedsRecords() {
		if support, ok := formatSupportFor(cfg.InputFormat); ok && support.newColumnDecoder != nil {
			handled, colErr := profileColumns(ctx, cfg, src, support, set)
			if handled {
				return options.Stats{}, colErr
			}
		}
	}

	result, err := consumeOpened(ctx, cfg, src, newCollector)
	return result.Stats, err
}

// profileColumns counts src column by column. handled is false when the input's shape needs records,
// in which case nothing has been counted.
func profileColumns(
	ctx context.Context,
	cfg options.Config,
	src Source,
	support formatSupport,
	set *profile.Set,
) (handled bool, err error) {
	dec, err := support.newColumnDecoder(cfg, src)
	if errors.Is(err, formatio.ErrNotColumnar) {
		return false, nil
	}
	if err != nil {
		return true, err
	}
	defer dec.Close()

	newSink := func() (formatio.ColumnSink, error) { return set.NewCollector() }
	return true, pool.RunColumns(ctx, cfg.Run.Workers, dec, newSink)
}
