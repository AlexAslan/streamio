package streamio_test

import (
	"bytes"
	"context"
	"io"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio"
)

// shortReaderAt serves data but reports end of file early, as a cut-off connection can when a
// range reader maps a truncated body to io.EOF.
type shortReaderAt struct {
	data  []byte
	limit int64
}

func (s shortReaderAt) ReadAt(p []byte, off int64) (int, error) {
	end := min(int64(len(s.data)), s.limit)
	if off >= end {
		return 0, io.EOF
	}
	n := copy(p, s.data[off:end])
	if off+int64(n) >= end && int64(n) < int64(len(p)) {
		return n, io.EOF
	}
	return n, nil
}

func TestProcessReaderAt_SourceEndingEarlyIsReportedClearly(t *testing.T) {
	t.Parallel()

	var b strings.Builder
	for range 5000 {
		b.WriteString(`{"id":1,"msg":"hello world","flag":true}` + "\n")
	}
	data := []byte(b.String())

	tests := []struct {
		name string
		src  streamio.Source
	}{
		{"ndjson cut mid-row", streamio.Source{
			Reader: shortReaderAt{data, int64(len(data)) / 2}, Size: int64(len(data)), Name: "remote.ndjson",
		}},
		{"ndjson cut on a row boundary", streamio.Source{
			Reader: shortReaderAt{data, 40 * 100}, Size: int64(len(data)), Name: "remote.ndjson",
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := streamio.ProcessReaderAt(context.Background(), tt.src,
				func(context.Context, []byte) error { return nil }, streamio.WithParallelWorkers(2))
			require.Error(t, err)
			require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			assert.Contains(t, err.Error(), "remote.ndjson")
			assert.Contains(t, err.Error(), "source ended at byte")
		})
	}
}

func TestProcessReaderAt_CompleteSourceIsUnaffectedByTheGuard(t *testing.T) {
	t.Parallel()

	data := []byte("{\"a\":1}\n{\"a\":2}\n")
	var docs atomic.Int64
	res, err := streamio.ProcessReaderAt(context.Background(),
		streamio.Source{Reader: bytes.NewReader(data), Size: int64(len(data)), Name: "ok.ndjson"},
		func(context.Context, []byte) error { docs.Add(1); return nil })
	require.NoError(t, err)
	assert.Equal(t, int64(2), docs.Load())
	assert.Equal(t, int64(2), res.Stats.RowsRead)
}
