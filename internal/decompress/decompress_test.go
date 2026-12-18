package decompress_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/hex"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/andybalholm/brotli"
	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/ulikunitz/xz"

	"github.com/AlexAslan/streamio/internal/decompress"
	"github.com/AlexAslan/streamio/internal/options"
	"github.com/AlexAslan/streamio/internal/sniff"
	"github.com/AlexAslan/streamio/internal/streamsplit"
)

const payload = "id,name\n1,ann\n2,bob\n"

func gz(tb testing.TB, s string) []byte {
	tb.Helper()
	var b bytes.Buffer
	w := gzip.NewWriter(&b)
	_, err := w.Write([]byte(s))
	require.NoError(tb, err)
	require.NoError(tb, w.Close())
	return b.Bytes()
}

func zst(tb testing.TB, s string) []byte {
	tb.Helper()
	var b bytes.Buffer
	w, err := zstd.NewWriter(&b)
	require.NoError(tb, err)
	_, err = w.Write([]byte(s))
	require.NoError(tb, err)
	require.NoError(tb, w.Close())
	return b.Bytes()
}

func source(data []byte) options.Source {
	return options.Source{Reader: bytes.NewReader(data), Size: int64(len(data)), Name: "in.csv.gz"}
}

func readAll(tb testing.TB, src options.Source) string {
	tb.Helper()
	got, err := io.ReadAll(io.NewSectionReader(src.Reader, 0, src.Size))
	require.NoError(tb, err)
	return string(got)
}

func TestOpen_InMemory(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		c    options.Compression
		data []byte
	}{
		"gzip": {options.CompressionGzip, gz(t, payload)},
		"zstd": {options.CompressionZstd, zst(t, payload)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			src, closeFn, err := decompress.Open(context.Background(), source(tc.data), tc.c, decompress.Limits{})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, closeFn()) })

			assert.Equal(t, int64(len(payload)), src.Size)
			assert.Equal(t, payload, readAll(t, src))
			assert.Equal(t, "in.csv.gz", src.Name)
		})
	}
}

func TestOpen_SpoolsToDiskAndCleansUp(t *testing.T) {
	t.Parallel()

	big := strings.Repeat("abcdefghij\n", 1000)
	src, closeFn, err := decompress.Open(context.Background(), source(gz(t, big)),
		options.CompressionGzip, decompress.Limits{MemoryLimit: 100})
	require.NoError(t, err)

	f, ok := src.Reader.(*os.File)
	require.True(t, ok, "expected a spooled *os.File")
	name := f.Name()
	assert.Equal(t, big, readAll(t, src))

	require.NoError(t, closeFn())
	_, statErr := os.Stat(name)
	assert.ErrorIs(t, statErr, os.ErrNotExist)
}

func TestOpen_GzipMultiMember(t *testing.T) {
	t.Parallel()

	data := append(gz(t, "a\n"), gz(t, "b\n")...)
	src, closeFn, err := decompress.Open(context.Background(), source(data), options.CompressionGzip, decompress.Limits{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFn() })

	assert.Equal(t, "a\nb\n", readAll(t, src))
}

func TestOpen_MaxSize(t *testing.T) {
	t.Parallel()

	_, _, err := decompress.Open(context.Background(), source(gz(t, strings.Repeat("x", 10_000))),
		options.CompressionGzip, decompress.Limits{MaxSize: 100})
	require.ErrorIs(t, err, decompress.ErrTooLarge)
}

func TestOpen_Errors(t *testing.T) {
	t.Parallel()

	_, _, err := decompress.Open(context.Background(), source([]byte("not gzip")),
		options.CompressionGzip, decompress.Limits{})
	require.Error(t, err)

	_, _, err = decompress.Open(context.Background(), source([]byte(payload)),
		options.CompressionNone, decompress.Limits{})
	require.ErrorIs(t, err, decompress.ErrNotCompressed)
}

func TestOpen_ContextCancelled(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, _, err := decompress.Open(ctx, source(gz(t, payload)), options.CompressionGzip, decompress.Limits{})
	require.ErrorIs(t, err, context.Canceled)
}

// bzip2Payload is payload compressed by the reference bzip2 tool; the Go ecosystem has no bzip2
// writer to generate it with.
const bzip2Payload = "425a6839314159265359a9bf734400000759000010000430003623a0002281e23210340d04d03" +
	"47414e38211d782ee48a70a121537ee6880"

// closeWriter is an io.WriteCloser every codec's writer satisfies.
type closeWriter interface {
	io.Writer
	io.Closer
}

func encode(tb testing.TB, s string, newWriter func(io.Writer) closeWriter) []byte {
	tb.Helper()

	var b bytes.Buffer
	w := newWriter(&b)
	_, err := w.Write([]byte(s))
	require.NoError(tb, err)
	require.NoError(tb, w.Close())
	return b.Bytes()
}

func TestOpen_EveryCodec(t *testing.T) {
	t.Parallel()

	bz, err := hex.DecodeString(bzip2Payload)
	require.NoError(t, err)

	cases := []struct {
		name string
		c    options.Compression
		data []byte
	}{
		{"bzip2", options.CompressionBzip2, bz},
		{"xz", options.CompressionXZ, encode(t, payload, func(w io.Writer) closeWriter {
			xw, xerr := xz.NewWriter(w)
			require.NoError(t, xerr)
			return xw
		})},
		{"lz4", options.CompressionLZ4, encode(t, payload, func(w io.Writer) closeWriter {
			return lz4.NewWriter(w)
		})},
		{"snappy", options.CompressionSnappy, encode(t, payload, func(w io.Writer) closeWriter {
			return snappy.NewBufferedWriter(w)
		})},
		{"brotli", options.CompressionBrotli, encode(t, payload, func(w io.Writer) closeWriter {
			return brotli.NewWriter(w)
		})},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			src, closeFn, openErr := decompress.Open(context.Background(), source(tc.data), tc.c, decompress.Limits{})
			require.NoError(t, openErr)
			t.Cleanup(func() { require.NoError(t, closeFn()) })

			assert.Equal(t, payload, readAll(t, src))
		})
	}
}

func TestOpen_SpoolsEveryCodec(t *testing.T) {
	t.Parallel()

	big := strings.Repeat("abcdefghij\n", 2000)
	cases := []struct {
		newWriter func(io.Writer) closeWriter
		name      string
		c         options.Compression
	}{
		{func(w io.Writer) closeWriter { return lz4.NewWriter(w) }, "lz4", options.CompressionLZ4},
		{func(w io.Writer) closeWriter { return snappy.NewBufferedWriter(w) }, "snappy", options.CompressionSnappy},
		{func(w io.Writer) closeWriter { return brotli.NewWriter(w) }, "brotli", options.CompressionBrotli},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			src, closeFn, err := decompress.Open(context.Background(),
				source(encode(t, big, tc.newWriter)), tc.c, decompress.Limits{MemoryLimit: 100})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, closeFn()) })

			_, isFile := src.Reader.(*os.File)
			assert.True(t, isFile)
			assert.Equal(t, big, readAll(t, src))
		})
	}
}

func TestOpenStreaming_AcceptedInputIsStreamedWhateverItsSize(t *testing.T) {
	t.Parallel()

	for name, n := range map[string]int{"tiny": 10, "under the limit": 1000, "over the limit": 100_000} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			payload := strings.Repeat("a row of text\n", n/14+1)
			var head []byte
			src, closeFn, streamed, err := decompress.OpenStreaming(context.Background(), source(gz(t, payload)),
				options.CompressionGzip, decompress.Limits{
					MemoryLimit: 50_000,
					Stream:      func(h []byte) bool { head = h; return true },
				})
			require.NoError(t, err)
			t.Cleanup(func() { _ = closeFn() })

			assert.True(t, streamed)
			stream, ok := streamsplit.From(src.Reader)
			require.True(t, ok)
			got, err := io.ReadAll(stream)
			require.NoError(t, err)
			assert.Equal(t, payload, string(got), "the head is not lost from the stream")
			assert.Equal(t, payload[:len(head)], string(head))
			assert.LessOrEqual(t, len(head), sniff.HeadSize)
		})
	}
}

func TestOpenStreaming_RefusedInputIsBufferedOrSpooled(t *testing.T) {
	t.Parallel()

	payload := strings.Repeat("a row of text\n", 5000)
	refuse := func([]byte) bool { return false }

	small, closeSmall, streamed, err := decompress.OpenStreaming(context.Background(), source(gz(t, payload)),
		options.CompressionGzip, decompress.Limits{Stream: refuse})
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeSmall() })
	assert.False(t, streamed)
	assert.Equal(t, payload, readAll(t, small))

	big, closeBig, streamed, err := decompress.OpenStreaming(context.Background(), source(gz(t, payload)),
		options.CompressionGzip, decompress.Limits{Stream: refuse, MemoryLimit: 100})
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeBig() })
	assert.False(t, streamed)
	_, isFile := big.Reader.(*os.File)
	assert.True(t, isFile, "past the memory limit it is spooled")
	assert.Equal(t, payload, readAll(t, big))
}
