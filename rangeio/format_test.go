package rangeio_test

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/rangeio"
	"github.com/AlexAslan/streamio/record"
)

const formatRows = 3000

// formatFixture is the same rows in one format, plus the options that read it.
type formatFixture struct {
	name string
	data []byte
	opts []streamio.Option
}

func ndjsonFixture() []byte {
	var b bytes.Buffer
	for i := range formatRows {
		fmt.Fprintf(&b, `{"id":%d,"msg":"line %d with \"quotes\"","ok":%t,"f":%v}`+"\n", i, i, i%2 == 0, float64(i)+0.25)
	}
	return b.Bytes()
}

// convert runs data through ProcessReaderAt to produce the same rows in another format. A single worker
// and a batch larger than the data give exactly one document, which is a complete file.
func convert(t *testing.T, data []byte, to streamio.Format) []byte {
	t.Helper()

	var docs [][]byte
	_, err := streamio.ProcessReaderAt(context.Background(),
		streamio.Source{Reader: bytes.NewReader(data), Size: int64(len(data)), Name: "in.ndjson"},
		func(_ context.Context, doc []byte) error {
			docs = append(docs, bytes.Clone(doc))
			return nil
		},
		streamio.WithOutputFormat(to), streamio.WithParallelWorkers(1), streamio.WithBatchSize(formatRows*2))
	require.NoError(t, err)
	require.Len(t, docs, 1)
	return docs[0]
}

func formatFixtures(t *testing.T) []formatFixture {
	t.Helper()

	nd := ndjsonFixture()
	return []formatFixture{
		{name: "in.ndjson", data: nd},
		{name: "in.csv", data: convert(t, nd, streamio.FormatCSV)},
		{name: "in.tsv", data: convert(t, nd, streamio.FormatTSV)},
		{name: "in.parquet", data: convert(t, nd, streamio.FormatParquet)},
		{name: "in.arrow", data: convert(t, nd, streamio.FormatArrow)},
	}
}

// readLines reads src as JSON documents and returns every line, sorted, since workers deliver in any order.
func readLines(t *testing.T, src streamio.Source, opts ...streamio.Option) []string {
	t.Helper()

	var mu atomic.Pointer[[]string]
	mu.Store(&[]string{})
	collect := func(_ context.Context, doc []byte) error {
		for {
			old := mu.Load()
			next := append(slices.Clone(*old), strings.Split(strings.TrimSpace(string(doc)), "\n")...)
			if mu.CompareAndSwap(old, &next) {
				return nil
			}
		}
	}
	all := make([]streamio.Option, 0, len(opts)+2)
	all = append(all, streamio.WithOutputFormat(streamio.FormatJSON), streamio.WithParallelWorkers(4))
	all = append(all, opts...)
	opts = all
	_, err := streamio.ProcessReaderAt(context.Background(), src, collect, opts...)
	require.NoError(t, err)

	lines := slices.Clone(*mu.Load())
	slices.Sort(lines)
	return lines
}

func TestReaderAt_FormatsMatchLocalReads(t *testing.T) {
	t.Parallel()

	for _, fx := range formatFixtures(t) {
		t.Run(fx.name, func(t *testing.T) {
			t.Parallel()

			local := readLines(t, streamio.Source{
				Reader: bytes.NewReader(fx.data), Size: int64(len(fx.data)), Name: fx.name,
			}, fx.opts...)
			require.Len(t, local, formatRows)

			fake := newFake(fx.data)
			// Small blocks make every format cross many block boundaries.
			r := openFake(t, fake, rangeio.WithBlockSize(4096), rangeio.WithWorkers(4))
			remote := readLines(t, streamio.Source{Reader: r, Size: r.Size(), Name: fx.name}, fx.opts...)

			assert.Equal(t, local, remote)
			assert.Zero(t, fake.violations.Load())
			assert.Positive(t, r.Stats().Requests)
		})
	}
}

type countingConsumer struct{ rows *atomic.Int64 }

func (c countingConsumer) ConsumeBatch(b record.Batch) error {
	c.rows.Add(int64(b.Rows))
	return nil
}

func TestReaderAt_ColumnsMatchLocalReads(t *testing.T) {
	t.Parallel()

	for _, fx := range formatFixtures(t) {
		if !strings.HasSuffix(fx.name, ".parquet") && !strings.HasSuffix(fx.name, ".arrow") {
			continue
		}
		t.Run(fx.name, func(t *testing.T) {
			t.Parallel()

			var rows atomic.Int64
			r := openFake(t, newFake(fx.data), rangeio.WithBlockSize(4096), rangeio.WithWorkers(4))
			err := streamio.ConsumeColumnsReaderAt(context.Background(),
				streamio.Source{Reader: r, Size: r.Size(), Name: fx.name},
				func() (streamio.ColumnConsumer, error) { return countingConsumer{&rows}, nil },
				streamio.WithColumns("id", "msg"), streamio.WithParallelWorkers(4))
			require.NoError(t, err)
			assert.Equal(t, int64(formatRows), rows.Load())
		})
	}
}

func TestReaderAt_ColumnProjectionFetchesLessThanTheFile(t *testing.T) {
	t.Parallel()

	parquet := convert(t, ndjsonFixture(), streamio.FormatParquet)
	fake := newFake(parquet)
	r := openFake(t, fake, rangeio.WithBlockSize(1024), rangeio.WithReadAhead(0), rangeio.WithWorkers(1))

	var rows atomic.Int64
	err := streamio.ConsumeColumnsReaderAt(context.Background(),
		streamio.Source{Reader: r, Size: r.Size(), Name: "in.parquet"},
		func() (streamio.ColumnConsumer, error) { return countingConsumer{&rows}, nil },
		streamio.WithColumns("id"), streamio.WithParallelWorkers(1))
	require.NoError(t, err)
	assert.Equal(t, int64(formatRows), rows.Load())
	assert.Less(t, r.Stats().Bytes, int64(len(parquet)), "one column of four is fetched, not the whole file")
}
