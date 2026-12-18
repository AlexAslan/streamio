package streamio_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/ulikunitz/xz"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/internal/options"
	"github.com/AlexAslan/streamio/record"
)

// smallMemoryLimit is below every dataset here, so a compressed input takes the large-input path (spooled to a temp
// file, or streamed) instead of staying in memory.
const smallMemoryLimit = 4 << 10

type codec struct {
	write func(io.Writer) (io.WriteCloser, error)
	ext   string
}

func codecs() map[string]codec {
	return map[string]codec{
		"gzip": {ext: ".gz", write: func(w io.Writer) (io.WriteCloser, error) { return gzip.NewWriter(w), nil }},
		"zstd": {ext: ".zst", write: func(w io.Writer) (io.WriteCloser, error) { return zstd.NewWriter(w) }},
		"xz":   {ext: ".xz", write: func(w io.Writer) (io.WriteCloser, error) { return xz.NewWriter(w) }},
		"lz4":  {ext: ".lz4", write: func(w io.Writer) (io.WriteCloser, error) { return lz4.NewWriter(w), nil }},
		"snappy": {ext: ".sz", write: func(w io.Writer) (io.WriteCloser, error) {
			return snappy.NewBufferedWriter(w), nil
		}},
		"brotli": {ext: ".br", write: func(w io.Writer) (io.WriteCloser, error) { return brotli.NewWriter(w), nil }},
	}
}

func compressWith(tb testing.TB, c codec, data string) []byte {
	tb.Helper()
	var b bytes.Buffer
	w, err := c.write(&b)
	require.NoError(tb, err)
	_, err = io.WriteString(w, data)
	require.NoError(tb, err)
	require.NoError(tb, w.Close())
	return b.Bytes()
}

// dataset is one input the compressed paths must read exactly as the plain path does.
type dataset struct {
	name string
	body string
	// file is the plain name; the codec's extension is appended for a compressed copy.
	file string
	opts []streamio.Option
}

func equivalenceDatasets() []dataset {
	var nd, csvQuoted, csvPlain, tsv strings.Builder
	csvQuoted.WriteString("id,name,note\n")
	tsv.WriteString("id\tname\n")
	for i := range 2000 {
		fmt.Fprintf(&nd, "{\"id\":%d,\"name\":\"user-%d\",\"tags\":[\"a\",\"b\"],\"nested\":{\"k\":%d}}\n", i, i, i%7)
		// Every fifth note holds a comma and a quoted newline, which a chunked scan can misread.
		note := "plain"
		if i%5 == 0 {
			note = `"two, lines` + "\n" + `second ""quoted"" line"`
		}
		fmt.Fprintf(&csvQuoted, "%d,user-%d,%s\n", i, i, note)
		fmt.Fprintf(&csvPlain, "%d,user-%d\n", i, i)
		fmt.Fprintf(&tsv, "%d\tuser-%d\n", i, i)
	}
	return []dataset{
		{name: "ndjson", body: nd.String(), file: "in.ndjson"},
		{
			name: "csv with a header and quoted newlines", body: csvQuoted.String(), file: "in.csv",
			opts: []streamio.Option{streamio.WithCSVHasHeader(true)},
		},
		{
			name: "csv without a header", body: csvPlain.String(), file: "in.csv",
			opts: []streamio.Option{streamio.WithCSVHasHeader(false)},
		},
		{
			name: "tsv", body: tsv.String(), file: "in.tsv",
			opts: []streamio.Option{streamio.WithInputFormat(streamio.FormatTSV), streamio.WithCSVHasHeader(true)},
		},
	}
}

func sourceOf(name string, data []byte) streamio.Source {
	return streamio.Source{Reader: bytes.NewReader(data), Size: int64(len(data)), Name: name}
}

func documentsOf(tb testing.TB, src streamio.Source, opts ...streamio.Option) []string {
	tb.Helper()
	var (
		mu   sync.Mutex
		docs []string
	)
	_, err := streamio.ProcessReaderAt(context.Background(), src, func(_ context.Context, doc []byte) error {
		mu.Lock()
		defer mu.Unlock()
		docs = append(docs, string(doc))
		return nil
	}, opts...)
	require.NoError(tb, err)
	sort.Strings(docs)
	return docs
}

// recordTally records what a consumer saw, in a form that does not depend on batch or worker order.
type recordTally struct {
	rows int64
	sum  int64
}

func (c *recordTally) Consume(batch []record.Record) error {
	for _, rec := range batch {
		c.rows++
		if v, ok := rec.Lookup("id"); ok && v.Kind == record.KindInt64 {
			c.sum += v.I64
		}
	}
	return nil
}

func tallyOf(tb testing.TB, src streamio.Source, opts ...streamio.Option) recordTally {
	tb.Helper()
	var (
		mu   sync.Mutex
		all  []*recordTally
		done recordTally
	)
	_, err := streamio.ConsumeReaderAt(context.Background(), src, func() (streamio.RecordConsumer, error) {
		mu.Lock()
		defer mu.Unlock()
		c := &recordTally{}
		all = append(all, c)
		return c, nil
	}, opts...)
	require.NoError(tb, err)
	for _, c := range all {
		done.rows += c.rows
		done.sum += c.sum
	}
	return done
}

// equivalenceMode is one way a compressed input is read: buffered in memory, spooled to a temp file, or streamed.
type equivalenceMode struct {
	name     string
	limit    int64
	noStream bool
}

// options returns the options that select the mode, with the given worker count.
func (m equivalenceMode) options(workers int) []streamio.Option {
	opts := []streamio.Option{streamio.WithParallelWorkers(workers), options.WithDecompressMemoryLimit(m.limit)}
	if m.noStream {
		opts = append(opts, options.WithoutStreaming())
	}
	return opts
}

// equivalenceModes lists the read paths. Buffered and spooled are what a Parquet or Arrow input takes, and a text
// input takes with streaming off; streamed is how a text input is read.
func equivalenceModes() []equivalenceMode {
	return []equivalenceMode{
		{"buffered", 0, true},
		{"spooled", smallMemoryLimit, true},
		{"streamed", 0, false},
	}
}

// TestCompressedInput_EqualsPlain pins what every compressed path must deliver: the rows of the plain file, whether
// the decompressed data fits in memory or takes the large-input path. It is the contract the large-input path is
// held to, whichever way that path reads the data.
func TestCompressedInput_EqualsPlain(t *testing.T) {
	t.Parallel()

	for _, ds := range equivalenceDatasets() {
		plain := []byte(ds.body)
		wantDocs := documentsOf(t, sourceOf(ds.file, plain), ds.opts...)
		require.Len(t, wantDocs, 2000)
		wantTally := tallyOf(t, sourceOf(ds.file, plain), ds.opts...)
		wantProfile, err := streamio.ProfileReaderAt(context.Background(), sourceOf(ds.file, plain),
			append([]streamio.Option{streamio.WithParallelWorkers(1)}, ds.opts...)...)
		require.NoError(t, err)

		for codecName, c := range codecs() {
			data := compressWith(t, c, ds.body)
			for _, mode := range equivalenceModes() {
				for _, workers := range []int{1, 4} {
					t.Run(fmt.Sprintf("%s/%s/%s/%d workers", ds.name, codecName, mode.name, workers), func(t *testing.T) {
						t.Parallel()
						opts := append(mode.options(workers), ds.opts...)
						name := ds.file + c.ext
						assert.Equal(t, wantDocs, documentsOf(t, sourceOf(name, data), opts...))
						assert.Equal(t, wantTally, tallyOf(t, sourceOf(name, data), opts...))
					})
				}

				t.Run(fmt.Sprintf("%s/%s/%s/profile", ds.name, codecName, mode.name), func(t *testing.T) {
					t.Parallel()
					opts := append(mode.options(1), ds.opts...)
					got, perr := streamio.ProfileReaderAt(context.Background(), sourceOf(ds.file+c.ext, data), opts...)
					require.NoError(t, perr)
					assert.Equal(t, wantProfile, got)
				})
			}
		}
	}
}

// Go has no bzip2 writer, so bzip2 is covered with the small fixture from input_test.go, and a limit below its size.
func TestCompressedInput_Bzip2LargeInputEqualsPlain(t *testing.T) {
	t.Parallel()

	raw, err := hex.DecodeString(inputNDJSONBzip2)
	require.NoError(t, err)
	want := documentsOf(t, sourceOf("in.ndjson", []byte(inputNDJSON)))
	require.Len(t, want, 3)

	for _, workers := range []int{1, 4} {
		got := documentsOf(t, sourceOf("in.ndjson.bz2", raw),
			streamio.WithParallelWorkers(workers), options.WithDecompressMemoryLimit(16))
		assert.Equal(t, want, got, "%d workers", workers)
	}
}

// spoolFiles counts the files in dir while a run is delivering rows, because the spool file is removed when the run
// ends, so only a look during the run can see it.
func spoolFiles(tb testing.TB, dir string, src streamio.Source, opts ...streamio.Option) (int, int) {
	tb.Helper()
	var seen, rows int
	var mu sync.Mutex
	_, err := streamio.ProcessReaderAt(context.Background(), src, func(_ context.Context, _ []byte) error {
		entries, rerr := os.ReadDir(dir)
		mu.Lock()
		defer mu.Unlock()
		if rerr == nil {
			seen = max(seen, len(entries))
		}
		rows++
		return nil
	}, opts...)
	require.NoError(tb, err)
	return seen, rows
}

// TestCompressedInput_LargeTextIsStreamedNotSpooled pins that NDJSON, CSV and TSV past the memory limit are read as
// a stream, so no temp file exists while rows are delivered, and that Parquet inside gzip still needs (and gets) one.
func TestCompressedInput_LargeTextIsStreamedNotSpooled(t *testing.T) {
	spoolDir := t.TempDir()
	t.Setenv("TMPDIR", spoolDir)

	for _, ds := range equivalenceDatasets() {
		data := compressWith(t, codecs()["gzip"], ds.body)
		opts := append([]streamio.Option{options.WithDecompressMemoryLimit(smallMemoryLimit)}, ds.opts...)
		seen, rows := spoolFiles(t, spoolDir, sourceOf(ds.file+".gz", data), opts...)
		assert.Equal(t, 2000, rows, ds.name)
		assert.Zero(t, seen, "%s: a streamed input must not be spooled to a temp file", ds.name)
	}

	// The same run with the streaming turned off sees the spool file, so the check above can fail.
	data := compressWith(t, codecs()["gzip"], equivalenceDatasets()[0].body)
	seen, _ := spoolFiles(t, spoolDir, sourceOf("in.ndjson.gz", data),
		options.WithDecompressMemoryLimit(smallMemoryLimit), options.WithoutStreaming())
	assert.Equal(t, 1, seen, "without streaming the input is spooled")
}
