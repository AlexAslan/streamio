package streamsplit_test

import (
	"bytes"
	"encoding/csv"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"

	"github.com/AlexAslan/streamio/internal/streamsplit"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// drain returns every chunk's data, copied, until the end or an error.
func drain(tb testing.TB, s *streamsplit.Splitter) ([]string, error) {
	tb.Helper()
	var chunks []string
	for {
		c, err := s.Next()
		if err != nil {
			return chunks, err
		}
		chunks = append(chunks, string(c.Data))
		c.Release()
	}
}

func TestSplitter_ChunksAreWholeRowsAndConcatenateToTheInput(t *testing.T) {
	t.Parallel()

	input := "a,1\nb,2\nc,3\nd,4\ne,5\n"
	for size := 1; size <= len(input)+2; size++ {
		chunks, err := drain(t, streamsplit.New(strings.NewReader(input), streamsplit.Config{ChunkSize: size}))
		require.ErrorIs(t, err, io.EOF)
		assert.Equal(t, input, strings.Join(chunks, ""), "size %d", size)
		for _, c := range chunks {
			assert.True(t, strings.HasSuffix(c, "\n"), "size %d: chunk %q does not end on a row", size, c)
		}
	}
}

func TestSplitter_AFinalRowWithoutANewlineIsKept(t *testing.T) {
	t.Parallel()

	chunks, err := drain(t, streamsplit.New(strings.NewReader("a\nb\nc"), streamsplit.Config{ChunkSize: 2}))
	require.ErrorIs(t, err, io.EOF)
	assert.Equal(t, "a\nb\nc", strings.Join(chunks, ""))
}

func TestSplitter_EmptyInputIsEOF(t *testing.T) {
	t.Parallel()

	_, err := streamsplit.New(strings.NewReader(""), streamsplit.Config{ChunkSize: 8}).Next()
	require.ErrorIs(t, err, io.EOF)
}

func TestSplitter_ARowLongerThanTheChunkIsNotCut(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("x", 1000) + "\n"
	chunks, err := drain(t, streamsplit.New(strings.NewReader("a\n"+long+"b\n"), streamsplit.Config{ChunkSize: 8}))
	require.ErrorIs(t, err, io.EOF)
	assert.Equal(t, "a\n"+long+"b\n", strings.Join(chunks, ""))
	whole := false
	for _, c := range chunks {
		whole = whole || strings.Contains(c, long)
	}
	assert.True(t, whole, "the long row is in one chunk, not cut")
}

func TestSplitter_QuotedNewlinesNeverSplitARow(t *testing.T) {
	t.Parallel()

	input := "id,note\n1,\"line one\nline two\"\n2,\"say \"\"hi\"\"\nthere\"\n3,plain\n"
	for size := 1; size <= len(input)+2; size++ {
		chunks, err := drain(t, streamsplit.New(strings.NewReader(input),
			streamsplit.Config{ChunkSize: size, QuoteAware: true}))
		require.ErrorIs(t, err, io.EOF)
		assert.Equal(t, input, strings.Join(chunks, ""), "size %d", size)
		for _, c := range chunks {
			// Each chunk parses as CSV on its own, so no row was cut in half.
			r := csv.NewReader(strings.NewReader(c))
			r.FieldsPerRecord = -1
			_, perr := r.ReadAll()
			require.NoError(t, perr, "size %d: chunk %q", size, c)
		}
	}
}

func TestSplitter_WithoutQuoteAwarenessAQuotedNewlineIsASplitPoint(t *testing.T) {
	t.Parallel()

	// The NDJSON setting: the cut is the last newline, wherever it is.
	chunks, err := drain(t, streamsplit.New(strings.NewReader("a\"\nb\"\nc\n"), streamsplit.Config{ChunkSize: 3}))
	require.ErrorIs(t, err, io.EOF)
	assert.Greater(t, len(chunks), 1)
}

func TestSplitter_ARowOverTheLimitFails(t *testing.T) {
	t.Parallel()

	s := streamsplit.New(strings.NewReader(strings.Repeat("x", 5000)),
		streamsplit.Config{Name: "obj.csv", ChunkSize: 16, MaxRow: 1024})
	_, err := s.Next()
	require.ErrorIs(t, err, streamsplit.ErrRowTooLong)
	assert.Contains(t, err.Error(), "obj.csv")

	_, again := s.Next()
	require.ErrorIs(t, again, streamsplit.ErrRowTooLong, "the error is sticky")
}

var errBoom = errors.New("boom")

func TestSplitter_AReadErrorDeliversTheRowsBeforeItThenFails(t *testing.T) {
	t.Parallel()

	r := io.MultiReader(strings.NewReader("a\nb\nc\npartial"), iotest.ErrReader(errBoom))
	chunks, err := drain(t, streamsplit.New(r, streamsplit.Config{Name: "obj.gz", ChunkSize: 4}))

	require.ErrorIs(t, err, errBoom)
	assert.Contains(t, err.Error(), "obj.gz")
	require.NotErrorIs(t, err, io.EOF)
	assert.Equal(t, "a\nb\nc\n", strings.Join(chunks, ""), "the unfinished row is dropped, whole rows are kept")
}

func TestSplitter_AStuckReaderFails(t *testing.T) {
	t.Parallel()

	_, err := streamsplit.New(stuck{}, streamsplit.Config{ChunkSize: 8}).Next()
	require.ErrorIs(t, err, io.ErrNoProgress)
}

type stuck struct{}

func (stuck) Read([]byte) (int, error) { return 0, nil }

func TestSplitter_OneByteReadsGiveTheSameChunks(t *testing.T) {
	t.Parallel()

	input := strings.Repeat("row,\"a\nb\",c\n", 50)
	want, _ := drain(t, streamsplit.New(strings.NewReader(input), streamsplit.Config{ChunkSize: 64, QuoteAware: true}))
	got, err := drain(t, streamsplit.New(iotest.OneByteReader(strings.NewReader(input)),
		streamsplit.Config{ChunkSize: 64, QuoteAware: true}))
	require.ErrorIs(t, err, io.EOF)
	assert.Equal(t, want, got)
}

func TestSplitter_ConcurrentCallersSeeEveryRowOnce(t *testing.T) {
	t.Parallel()

	var sb strings.Builder
	for i := range 5000 {
		sb.WriteString(strings.Repeat("x", i%40))
		sb.WriteString("\n")
	}
	input := sb.String()
	s := streamsplit.New(strings.NewReader(input), streamsplit.Config{ChunkSize: 256})

	var (
		mu    sync.Mutex
		total int
		wg    sync.WaitGroup
	)
	for range 8 {
		wg.Go(func() {
			for {
				c, err := s.Next()
				if err != nil {
					return
				}
				n := bytes.Count(c.Data, []byte{'\n'})
				c.Release()
				mu.Lock()
				total += n
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	assert.Equal(t, 5000, total)
}

func FuzzSplitter_QuoteAwareMatchesCSV(f *testing.F) {
	f.Add("a,b\n1,\"x\ny\"\n", 3)
	f.Add("\"\"\"\n\"\n", 1)
	f.Add("a\r\nb\r\n", 2)
	f.Fuzz(func(t *testing.T, input string, size int) {
		size = size%64 + 1
		if size < 1 {
			size = 1
		}
		chunks, err := drain(t, streamsplit.New(strings.NewReader(input),
			streamsplit.Config{ChunkSize: size, QuoteAware: true}))
		require.ErrorIs(t, err, io.EOF)
		require.Equal(t, input, strings.Join(chunks, ""))

		// For input encoding/csv accepts, every cut is a row boundary encoding/csv agrees with.
		r := csv.NewReader(strings.NewReader(input))
		r.FieldsPerRecord = -1
		if _, perr := r.ReadAll(); perr != nil {
			return
		}
		ends := map[int]bool{0: true}
		rr := csv.NewReader(strings.NewReader(input))
		rr.FieldsPerRecord = -1
		for {
			if _, rerr := rr.Read(); rerr != nil {
				break
			}
			ends[int(rr.InputOffset())] = true
		}
		off := 0
		for _, c := range chunks {
			off += len(c)
			// encoding/csv skips blank lines, so it reports no row end after one: a cut there is as good as the
			// row end before it.
			back := off
			for back > 0 && !ends[back] && (input[back-1] == '\n' || input[back-1] == '\r') {
				back--
			}
			require.True(t, ends[back], "cut at %d is not a row boundary of %q", off, input)
		}
	})
}

func TestSplitter_ChunksStartSmallAndGrowToTheChunkSize(t *testing.T) {
	t.Parallel()

	input := strings.Repeat("0123456789abcdef\n", 1<<17) // about 2 MiB
	chunks, err := drain(t, streamsplit.New(strings.NewReader(input), streamsplit.Config{ChunkSize: 1 << 20}))
	require.ErrorIs(t, err, io.EOF)
	require.Greater(t, len(chunks), 3)
	assert.Less(t, len(chunks[0]), 300<<10, "the first rows come after a short read")
	assert.Greater(t, len(chunks[1]), len(chunks[0]))
	assert.Equal(t, input, strings.Join(chunks, ""))
}
