package decompress_test

import (
	"bytes"
	"compress/gzip"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/internal/decompress"
	"github.com/AlexAslan/streamio/internal/options"
)

func TestForwardReader_ReadsInOrderAndKeepsTheHead(t *testing.T) {
	t.Parallel()

	data := strings.Repeat("0123456789", 100)
	f := decompress.NewForwardReader(strings.NewReader(data), "obj")

	got := make([]byte, 20)
	n, err := f.ReadAt(got, 0)
	require.NoError(t, err)
	assert.Equal(t, 20, n)
	assert.Equal(t, data[:20], string(got))

	// The head can be read again, which is how a format sniff followed by a CSV header read works.
	again := make([]byte, 10)
	_, err = f.ReadAt(again, 5)
	require.NoError(t, err)
	assert.Equal(t, data[5:15], string(again))

	// A read that starts in the head and ends past it continues from the stream.
	span := make([]byte, 30)
	_, err = f.ReadAt(span, 10)
	require.NoError(t, err)
	assert.Equal(t, data[10:40], string(span))

	// A forward jump skips the bytes in between.
	skip := make([]byte, 5)
	_, err = f.ReadAt(skip, 500)
	require.NoError(t, err)
	assert.Equal(t, data[500:505], string(skip))
}

func TestForwardReader_EndOfStreamIsEOF(t *testing.T) {
	t.Parallel()

	f := decompress.NewForwardReader(strings.NewReader("abc"), "obj")
	p := make([]byte, 10)
	n, err := f.ReadAt(p, 0)
	assert.Equal(t, 3, n)
	require.ErrorIs(t, err, io.EOF)

	// The end stays the end.
	n, err = f.ReadAt(p, 3)
	assert.Zero(t, n)
	require.ErrorIs(t, err, io.EOF)
}

func TestForwardReader_ReadingBehindTheHeadIsRefused(t *testing.T) {
	t.Parallel()

	big := strings.Repeat("x", 3<<20)
	f := decompress.NewForwardReader(strings.NewReader(big), "obj")
	_, err := f.ReadAt(make([]byte, 2<<20), 0)
	require.NoError(t, err)

	// 1.5 MiB is inside the 2 MiB already read, but outside the 1 MiB kept.
	_, err = f.ReadAt(make([]byte, 10), 1536<<10)
	require.ErrorIs(t, err, decompress.ErrOutOfOrder)
	assert.Contains(t, err.Error(), "obj")
}

func TestForwardReader_ATruncatedStreamIsAnErrorNotAnEnd(t *testing.T) {
	t.Parallel()

	var b bytes.Buffer
	zw := gzip.NewWriter(&b)
	_, err := zw.Write(bytes.Repeat([]byte("row of text\n"), 50_000))
	require.NoError(t, err)
	require.NoError(t, zw.Close())
	cut := b.Bytes()[:b.Len()/2]

	zr, err := decompress.NewReader(bytes.NewReader(cut), options.CompressionGzip)
	require.NoError(t, err)
	f := decompress.NewForwardReader(zr, "obj.gz")
	p := make([]byte, 1<<20)
	_, err = f.ReadAt(p, 0)
	require.Error(t, err)
	require.NotErrorIs(t, err, io.EOF, "a cut stream must not read as a clean end")
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	assert.Contains(t, err.Error(), "obj.gz")
}
