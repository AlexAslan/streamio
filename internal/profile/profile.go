// Package profile summarizes a stream of canonical records: how many there are, how often each
// attribute is non-empty, and which values occur most.
package profile

import (
	"bytes"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/AlexAslan/streamio/internal/formatio"
	"github.com/AlexAslan/streamio/record"
)

// minWorkerDistinct is the least a worker tracks exactly when MaxDistinct is shared across workers.
const minWorkerDistinct = 10_000

// Defaults for the knobs Config leaves at zero.
const (
	DefaultTopN        = 10
	DefaultMaxDistinct = 100_000
	// MaxColumns bounds how many distinct attribute paths a profile reports, so a map column with
	// unbounded keys can't grow it without limit.
	MaxColumns = 4096
)

// listValue is the single value a non-empty list column is counted under.
const listValue = "[list]"

// heapArity is the number of children of each node in the binary heaps below.
const heapArity = 2

// Config tunes a profile run; zero fields take the defaults above.
type Config struct {
	// Columns, when non-empty, restricts the profile to these attribute paths and everything
	// nested under them.
	Columns []string
	// TopN is how many most-frequent values to keep per attribute.
	TopN int
	// MaxDistinct is how many distinct values are tracked per attribute exactly before falling back
	// to approximate heavy-hitter counting. The budget is shared across the decode workers, each of
	// which tracks at least 10,000 (or MaxDistinct, if smaller).
	MaxDistinct int
}

// ValueCount is one value and how often it occurred.
type ValueCount struct {
	Value string
	Count int64
	// MaxError bounds how far Count may be from the true count; zero when the column is exact.
	MaxError int64
	// Pct is Count as a percentage (0–100) of all records.
	Pct float64
}

// Column summarizes one attribute path.
type Column struct {
	Name string
	// TopValues are the most frequent non-empty values, most frequent first.
	TopValues []ValueCount
	// NonEmpty counts the records where the attribute is present and neither null nor empty.
	NonEmpty int64
	// Pct is NonEmpty as a percentage (0–100) of all records.
	Pct float64
	// Distinct is how many distinct non-empty values were counted; a lower bound when
	// DistinctExact is false.
	Distinct int64
	// DistinctExact is false once any worker exceeded Config.MaxDistinct for this attribute:
	// TopValues counts are then estimates (see ValueCount.MaxError) and Distinct a lower bound.
	DistinctExact bool
}

// Profile is a finished summary.
type Profile struct {
	Columns []Column
	Records int64
	// ColumnsTruncated is true when more than MaxColumns attribute paths were seen and the rest
	// were left out.
	ColumnsTruncated bool
}

// Set hands out one Collector per decode worker and merges them into a Profile once the run ends.
type Set struct {
	collectors []*Collector
	cfg        Config
	mu         sync.Mutex
	// records is how many records every collector has counted so far, kept for progress reports.
	records atomic.Int64
}

// Records is how many records the collectors have counted so far. It is safe to call while they run.
func (s *Set) Records() int64 { return s.records.Load() }

// NewSet returns an empty Set using cfg, with zero fields defaulted.
func NewSet(cfg Config) *Set {
	if cfg.TopN <= 0 {
		cfg.TopN = DefaultTopN
	}
	if cfg.MaxDistinct <= 0 {
		cfg.MaxDistinct = DefaultMaxDistinct
	}
	return &Set{cfg: cfg}
}

// workerLimit is how many distinct values one worker tracks per attribute exactly. MaxDistinct is
// shared across the workers so memory does not grow with their number, but no worker gets less
// than minWorkerDistinct (or MaxDistinct, if that is smaller).
//
// It is read when a column is first seen, by which point every worker's collector is registered.
func (s *Set) workerLimit() int {
	s.mu.Lock()
	workers := max(len(s.collectors), 1)
	s.mu.Unlock()

	return max(s.cfg.MaxDistinct/workers, min(minWorkerDistinct, s.cfg.MaxDistinct))
}

// NewCollector builds a worker-local Collector and registers it for the final merge.
func (s *Set) NewCollector() (*Collector, error) {
	c := newCollector(s.cfg, s)

	s.mu.Lock()
	defer s.mu.Unlock()
	s.collectors = append(s.collectors, c)
	return c, nil
}

// column is one attribute path's running counts inside a single worker.
type column struct {
	// render, when set, means counts holds raw column values rather than text; fixed says whether
	// they are fixed-width.
	render formatio.Renderer
	name   string
	counts counter
	// nonEmpty counts the records where the attribute was present and not empty.
	nonEmpty int64
	fixed    bool
	// stamp is the number of the last record that touched this column, so an attribute repeated
	// within one record is counted once.
	stamp int64
}

// cachedColumn remembers which column a top-level field position resolved to.
type cachedColumn struct {
	col  *column
	name string
	ok   bool
}

// Collector aggregates the records one decode worker sees. It is a streamio.RecordConsumer, so the
// pool drives it exactly as it would an encoder; it never produces a document.
type Collector struct {
	// index maps an attribute path to its position in cols, or to -1 for a path that is excluded.
	index map[string]int
	only  map[string]struct{}
	set   *Set
	cols  []*column
	// cache is indexed by a field's position in the record, so flat records skip hashing the path.
	cache     []cachedColumn
	path      []byte
	scratch   []byte
	records   int64
	negatives int
	truncated bool
}

func newCollector(cfg Config, set *Set) *Collector {
	c := &Collector{index: make(map[string]int), set: set}
	if len(cfg.Columns) > 0 {
		c.only = make(map[string]struct{}, len(cfg.Columns))
		for _, name := range cfg.Columns {
			c.only[name] = struct{}{}
		}
	}
	return c
}

// Consume folds batch into the collector's counts.
func (c *Collector) Consume(batch []record.Record) error {
	for _, rec := range batch {
		c.records++
		c.walk(rec, 0, false)
	}
	c.set.records.Add(int64(len(batch)))
	return nil
}

// walk visits every field of rec. c.path[:prefix] holds the dotted path of rec's parent, and
// nested says rec is a map's entries rather than a top-level record (so a dot, even after an empty
// parent name, separates path segments).
func (c *Collector) walk(rec record.Record, prefix int, nested bool) {
	for i := range rec {
		f := &rec[i]

		if !nested && f.Value.Kind != record.KindMap {
			c.record(c.topLevel(i, f.Name), &f.Value)
			continue
		}

		c.path = c.path[:prefix]
		if nested {
			c.path = append(c.path, '.')
		}
		c.path = append(c.path, f.Name...)

		switch {
		case f.Value.Kind != record.KindMap:
			c.record(c.lookup(), &f.Value)
		case len(f.Value.Map) == 0:
			// An empty map still names an attribute, which is 0% filled rather than absent.
			c.record(c.lookup(), nil)
		default:
			c.walk(f.Value.Map, len(c.path), true)
		}
	}
}

// topLevel resolves the column for the top-level field at position i named name.
func (c *Collector) topLevel(i int, name string) *column {
	if i < len(c.cache) && c.cache[i].ok && c.cache[i].name == name {
		return c.cache[i].col
	}

	c.path = append(c.path[:0], name...)
	col := c.lookup()

	for len(c.cache) <= i {
		c.cache = append(c.cache, cachedColumn{})
	}
	c.cache[i] = cachedColumn{name: name, col: col, ok: true}
	return col
}

// lookup returns the column for the path in c.path, creating it. It returns nil for a path the
// profile excludes or can no longer track.
func (c *Collector) lookup() *column {
	if i, ok := c.index[string(c.path)]; ok {
		if i < 0 {
			return nil
		}
		return c.cols[i]
	}

	name := string(c.path)
	if !c.allowed(name) {
		// Remembered so the filter isn't re-checked per record, but only up to a bound: a map with
		// unbounded keys must not grow the index without limit.
		if c.negatives < MaxColumns {
			c.index[name] = -1
			c.negatives++
		}
		return nil
	}
	if len(c.cols) >= MaxColumns {
		c.truncated = true
		return nil
	}

	col := &column{name: name, counts: newCounter(c.set.workerLimit())}
	c.index[name] = len(c.cols)
	c.cols = append(c.cols, col)
	return col
}

// allowed reports whether the column filter admits name, either by name or through an ancestor.
func (c *Collector) allowed(name string) bool {
	if c.only == nil {
		return true
	}
	if _, ok := c.only[name]; ok {
		return true
	}
	for i := range len(name) {
		if name[i] != '.' {
			continue
		}
		if _, ok := c.only[name[:i]]; ok {
			return true
		}
	}
	return false
}

// record counts one occurrence of an attribute in the current record. A nil v registers the
// attribute without a value.
func (c *Collector) record(col *column, v *record.Value) {
	// The first occurrence within a record wins: counting a repeated attribute twice could push
	// non-empty past the record count.
	if col == nil || col.stamp == c.records {
		return
	}
	col.stamp = c.records
	if v == nil {
		return
	}

	key, ok := c.render(v)
	if !ok {
		return
	}
	col.nonEmpty++
	col.counts.add(key)
}

// render returns v's value as text for counting, in c.scratch or aliasing v. ok is false for an
// empty value: null, a zero-length string, or an empty list.
//
// Rendering is record.Value.AppendText, the converters' own formatting, so one value is one key
// whichever format it arrived in. A non-empty list is the one value that has no text of its own and
// counts under listValue.
func (c *Collector) render(v *record.Value) ([]byte, bool) {
	switch v.Kind {
	case record.KindBytes:
		return v.Str, len(v.Str) > 0
	case record.KindList:
		if len(v.List) == 0 {
			return nil, false
		}
		c.scratch = append(c.scratch[:0], listValue...)
		return c.scratch, true
	case record.KindNull, record.KindMap, record.KindBool, record.KindInt64, record.KindFloat64:
		var ok bool
		// A non-empty map is expanded by walk and never reaches here; AppendText reports it empty.
		c.scratch, ok = v.AppendText(c.scratch[:0])
		return c.scratch, ok
	}
	return nil, false
}

// merged is one attribute's counts combined across every worker.
type merged struct {
	name string
	// seen totals, per entry, the eviction floors of the workers that tracked it.
	seen []int64
	table
	// floorTotal sums the eviction floors of the workers that went approximate.
	floorTotal int64
	nonEmpty   int64
	approx     bool
}

// Merge combines every registered collector into one Profile. It consumes the collectors, so it
// must be called once, after the run has finished.
func (s *Set) Merge() Profile {
	s.mu.Lock()
	defer s.mu.Unlock()

	var (
		order  []*merged
		byName = make(map[string]*merged)
		out    Profile
	)
	for _, c := range s.collectors {
		out.Records += c.records
		out.ColumnsTruncated = out.ColumnsTruncated || c.truncated

		for _, col := range c.cols {
			m, ok := byName[col.name]
			if !ok {
				m = &merged{name: col.name, table: newTable()}
				byName[col.name] = m
				order = append(order, m)
			}
			m.absorb(col, !ok)
		}
	}

	// The cap is applied here, to the merged set, so which attributes survive doesn't depend on
	// how work happened to be split across workers.
	if len(order) > MaxColumns {
		order = order[:MaxColumns]
		out.ColumnsTruncated = true
	}

	out.Columns = make([]Column, 0, len(order))
	for _, m := range order {
		out.Columns = append(out.Columns, m.column(s.cfg.TopN, out.Records))
	}
	return out
}

// absorb adds one worker's column to m. The first worker's text counts are adopted as they are rather than copied.
func (m *merged) absorb(col *column, first bool) {
	m.absorbMeta(col)
	if col.render != nil && !col.counts.approximate() {
		// An exact column of raw values is rendered straight into the merged table: building a text table first would
		// insert every distinct value twice.
		m.absorbRendered(col)
		return
	}

	counts, _, floor := col.textCounts()
	if first {
		m.table, m.seen = *counts, slices.Repeat([]int64{floor}, counts.size())
		return
	}
	for e := range counts.n {
		key := counts.key(int32(e))
		h := counts.hashes[e]
		if have, slot := m.find(h, key); have >= 0 {
			m.n[have] += counts.n[e]
			m.over[have] += counts.over[e]
			m.seen[have] += floor
		} else {
			m.insert(slot, h, key, counts.n[e], counts.over[e])
			m.seen = append(m.seen, floor)
		}
	}
}

// absorbRendered adds an exact column of raw values to m, rendered as text. The column's eviction floor is zero, so
// no entry is seen late.
func (m *merged) absorbRendered(col *column) {
	var scratch []byte
	for e := range col.counts.n {
		scratch = col.render.AppendKey(scratch[:0], col.counts.key(int32(e)))
		h := hashOf(scratch)
		if have, slot := m.find(h, scratch); have >= 0 {
			m.n[have] += col.counts.n[e]
			m.over[have] += col.counts.over[e]
		} else {
			m.insert(slot, h, scratch, col.counts.n[e], col.counts.over[e])
			m.seen = append(m.seen, 0)
		}
	}
}

// absorbMeta adds one worker column's totals to m.
func (m *merged) absorbMeta(col *column) {
	m.nonEmpty += col.nonEmpty
	if col.counts.approximate() {
		m.approx = true
		m.floorTotal += col.counts.floor()
	}
}

// column renders m as a report column keeping the topN most frequent values.
func (m *merged) column(topN int, total int64) Column {
	col := Column{
		Name:          m.name,
		NonEmpty:      m.nonEmpty,
		Pct:           pct(m.nonEmpty, total),
		Distinct:      int64(m.size()),
		DistinctExact: !m.approx,
	}

	for _, e := range m.top(topN) {
		vc := ValueCount{Value: string(m.key(e)), Count: m.n[e], Pct: pct(m.n[e], total)}
		if m.approx {
			// A value is over-counted by at most its over, and under-counted by at most what the
			// workers that no longer tracked it could have seen.
			vc.MaxError = max(m.over[e], m.floorTotal-m.seen[e])
		}
		col.TopValues = append(col.TopValues, vc)
	}
	return col
}

// better orders entries most frequent first, ties by value so the order is deterministic.
func (t *table) better(a, b int32) bool {
	if t.n[a] != t.n[b] {
		return t.n[a] > t.n[b]
	}
	return bytes.Compare(t.key(a), t.key(b)) < 0
}

// top returns the n best entries, best first, in O(size · log n) using a bounded heap whose root is
// the worst entry kept so far.
func (t *table) top(n int) []int32 {
	h := make([]int32, 0, min(n, t.size()))
	for e := range t.n {
		e := int32(e)
		switch {
		case len(h) < n:
			h = append(h, e)
			for i := len(h) - 1; i > 0; {
				parent := (i - 1) / heapArity
				if !t.better(h[parent], h[i]) {
					break
				}
				h[parent], h[i] = h[i], h[parent]
				i = parent
			}
		case t.better(e, h[0]):
			h[0] = e
			t.siftDownWorst(h, 0)
		}
	}
	slices.SortFunc(h, func(a, b int32) int {
		switch {
		case t.better(a, b):
			return -1
		case t.better(b, a):
			return 1
		default:
			return 0
		}
	})
	return h
}

// siftDownWorst restores the heap whose root is the worst entry.
func (t *table) siftDownWorst(h []int32, i int) {
	for {
		worst := i
		if l := heapArity*i + 1; l < len(h) && t.better(h[worst], h[l]) {
			worst = l
		}
		if r := heapArity*i + heapArity; r < len(h) && t.better(h[worst], h[r]) {
			worst = r
		}
		if worst == i {
			return
		}
		h[i], h[worst] = h[worst], h[i]
		i = worst
	}
}

func pct(n, total int64) float64 {
	if total == 0 {
		return 0
	}
	return float64(n) * 100 / float64(total)
}
