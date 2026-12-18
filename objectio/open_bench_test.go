package objectio_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/objectio"
	"github.com/AlexAslan/streamio/rangeio"
)

// benchScale mirrors core's internal/benchdata.Pick, which this module cannot import.
func benchScale[T any](ci, local, large T) T { //nolint:ireturn // T is the caller's own type
	switch s := os.Getenv("STREAMIO_BENCH_SCALE"); s {
	case "ci":
		return ci
	case "large":
		return large
	case "", "local":
		return local
	default:
		panic(fmt.Sprintf("STREAMIO_BENCH_SCALE=%q: want ci, local or large", s))
	}
}

// ndjsonObject returns rows log-shaped NDJSON rows.
func ndjsonObject(rows int) []byte {
	var buf bytes.Buffer
	for i := range rows {
		fmt.Fprintf(&buf, `{"id":%d,"level":"info","host":"host-%d","message":"request %d served from cache"}`+"\n",
			i, i%97, i)
	}
	return buf.Bytes()
}

// BenchmarkE2E_OpenRead opens an https object and reads all of it as NDJSON, with the block size and read-ahead
// varied, against a server that delays every request. requests and %fetched show how well reads are coalesced.
func BenchmarkE2E_OpenRead(b *testing.B) {
	rows := benchScale(100_000, 400_000, 4_000_000)
	latency := benchScale(time.Millisecond, 5*time.Millisecond, 20*time.Millisecond)
	data := ndjsonObject(rows)

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(latency)
		http.ServeContent(w, r, "object.ndjson", time.Time{}, bytes.NewReader(data))
	}))
	b.Cleanup(srv.Close)
	tlsConfig := srv.Client().Transport.(*http.Transport).TLSClientConfig //nolint:forcetypeassert // test server

	for _, block := range []int{256 << 10, 1 << 20, 4 << 20} {
		for _, readAhead := range []int{0, 4} {
			b.Run(fmt.Sprintf("block=%dKiB/readahead=%d", block>>10, readAhead), func(b *testing.B) {
				b.SetBytes(int64(len(data)))
				b.ReportAllocs()

				var stats rangeio.Stats
				for b.Loop() {
					stats = readObject(b, srv.URL+"/object.ndjson", rows, tlsConfig,
						rangeio.WithBlockSize(block), rangeio.WithReadAhead(readAhead))
				}
				b.ReportMetric(float64(stats.Requests), "requests")
				b.ReportMetric(100*float64(stats.Bytes)/float64(len(data)), "%fetched")
			})
		}
	}
}

// readObject opens url, reads every row of it, checks the count, and returns the reader's request statistics.
func readObject(b *testing.B, url string, wantRows int, tlsConfig *tls.Config, ropts ...rangeio.Option) rangeio.Stats {
	b.Helper()

	obj, err := objectio.Open(context.Background(), url,
		objectio.WithTLSConfig(tlsConfig), objectio.WithReaderOptions(ropts...))
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	defer obj.Close()

	res, err := streamio.ProcessReaderAt(context.Background(), obj.Source(),
		func(context.Context, []byte) error { return nil })
	if err != nil {
		b.Fatalf("ProcessReaderAt: %v", err)
	}
	if res.Stats.RowsRead != int64(wantRows) {
		b.Fatalf("RowsRead = %d, want %d", res.Stats.RowsRead, wantRows)
	}
	return obj.Stats()
}
