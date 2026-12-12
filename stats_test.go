package streamio_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/record"
)

// statsNDJSON has an empty string and a null, so both flavors of "empty" have to be handled the
// same way in every format. (A missing attribute can't appear here: the CSV, Parquet and Arrow
// encoders used to build the other fixtures reject schema drift.)
const statsNDJSON = `{"id":1,"name":"ann","country":"US"}
{"id":2,"name":"bob","country":"US"}
{"id":3,"name":"","country":"GR"}
{"id":4,"name":"dan","country":null}
{"id":5,"name":"eve","country":null}
`

// convertFixture writes NDJSON-derived content in format f to a new file and returns its path.
func convertFixture(t *testing.T, f streamio.Format, ext string) string {
	t.Helper()

	in := filepath.Join(t.TempDir(), "in.ndjson")
	require.NoError(t, os.WriteFile(in, []byte(statsNDJSON), 0o600))
	out := filepath.Join(t.TempDir(), "out."+ext)

	var buf bytes.Buffer
	var mu sync.Mutex
	_, err := streamio.ProcessFile(context.Background(), in,
		func(_ context.Context, doc []byte) error {
			mu.Lock()
			defer mu.Unlock()
			buf.Write(doc)
			if f == streamio.FormatJSON {
				buf.WriteByte('\n')
			}
			return nil
		},
		streamio.WithOutputFormat(f),
		streamio.WithSingleFileOutput(true),
		streamio.WithParallelWorkers(1),
		streamio.WithCSVHasHeader(true))
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(out, buf.Bytes(), 0o600))
	return out
}

func byName(p streamio.Profile) map[string]streamio.ColumnStats {
	m := make(map[string]streamio.ColumnStats, len(p.Columns))
	for _, c := range p.Columns {
		m[c.Name] = c
	}
	return m
}

func assertStatsFixtureProfile(t *testing.T, p streamio.Profile) {
	t.Helper()

	assert.Equal(t, int64(5), p.Records)
	cols := byName(p)
	require.Len(t, cols, 3)

	assert.Equal(t, int64(5), cols["id"].NonEmpty)
	assert.InDelta(t, 100.0, cols["id"].Pct, 1e-9)
	assert.Equal(t, int64(5), cols["id"].Distinct)

	// name: "" is empty.
	assert.Equal(t, int64(4), cols["name"].NonEmpty)
	assert.InDelta(t, 80.0, cols["name"].Pct, 1e-9)

	// country: null is empty, and US is the top value.
	country := cols["country"]
	assert.Equal(t, int64(3), country.NonEmpty)
	assert.InDelta(t, 60.0, country.Pct, 1e-9)
	assert.Equal(t, int64(2), country.Distinct)
	assert.True(t, country.DistinctExact)
	require.Len(t, country.TopValues, 2)
	assert.Equal(t, streamio.ValueCount{Value: "US", Count: 2, Pct: 40.0}, country.TopValues[0])
	assert.Equal(t, streamio.ValueCount{Value: "GR", Count: 1, Pct: 20.0}, country.TopValues[1])
}

func TestProfileFile_SameAcrossFormats(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		format streamio.Format
		ext    string
	}{
		"ndjson":  {streamio.FormatJSON, "ndjson"},
		"csv":     {streamio.FormatCSV, "csv"},
		"tsv":     {streamio.FormatTSV, "tsv"},
		"parquet": {streamio.FormatParquet, "parquet"},
		"arrow":   {streamio.FormatArrow, "arrow"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			path := convertFixture(t, tc.format, tc.ext)
			var opts []streamio.Option
			if tc.format == streamio.FormatCSV || tc.format == streamio.FormatTSV {
				opts = append(opts, streamio.WithCSVHasHeader(true))
			}

			p, err := streamio.ProfileFile(context.Background(), path, opts...)
			require.NoError(t, err)
			assertStatsFixtureProfile(t, p)
		})
	}
}

func TestProfileFile_WorkerCountDoesNotChangeResult(t *testing.T) {
	t.Parallel()

	var sb strings.Builder
	for i := range 5000 {
		sb.WriteString(`{"id":`)
		sb.WriteString(strings.Repeat("1", i%7+1))
		sb.WriteString(`,"bucket":"b`)
		sb.WriteString(strings.Repeat("x", i%3))
		sb.WriteString("\"}\n")
	}
	path := filepath.Join(t.TempDir(), "big.ndjson")
	require.NoError(t, os.WriteFile(path, []byte(sb.String()), 0o600))

	one, err := streamio.ProfileFile(context.Background(), path,
		streamio.WithParallelWorkers(1), streamio.WithChunkSize(4096))
	require.NoError(t, err)
	many, err := streamio.ProfileFile(context.Background(), path,
		streamio.WithParallelWorkers(8), streamio.WithChunkSize(4096))
	require.NoError(t, err)

	assert.Equal(t, int64(5000), one.Records)
	assert.Equal(t, one.Records, many.Records)
	assert.Equal(t, byName(one), byName(many))
}

func TestProfileFile_MaxDistinctMarksInexact(t *testing.T) {
	t.Parallel()

	var sb strings.Builder
	for i := range 100 {
		sb.WriteString(`{"k":"v`)
		sb.WriteString(strings.Repeat("a", i))
		sb.WriteString("\"}\n")
	}
	path := filepath.Join(t.TempDir(), "hc.ndjson")
	require.NoError(t, os.WriteFile(path, []byte(sb.String()), 0o600))

	p, err := streamio.ProfileFile(context.Background(), path,
		streamio.WithProfileMaxDistinct(10), streamio.WithParallelWorkers(1))
	require.NoError(t, err)

	k := byName(p)["k"]
	assert.Equal(t, int64(100), k.NonEmpty, "non-empty is exact even past the distinct cap")
	assert.Equal(t, int64(10), k.Distinct)
	assert.False(t, k.DistinctExact)
}

func TestProfileFile_TopNAndColumns(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "in.ndjson")
	require.NoError(t, os.WriteFile(path, []byte(statsNDJSON), 0o600))

	p, err := streamio.ProfileFile(context.Background(), path,
		streamio.WithProfileTopN(1), streamio.WithProfileColumns("country"))
	require.NoError(t, err)

	require.Len(t, p.Columns, 1)
	assert.Equal(t, "country", p.Columns[0].Name)
	assert.Len(t, p.Columns[0].TopValues, 1)
	assert.Equal(t, "US", p.Columns[0].TopValues[0].Value)
}

func TestProfileFile_SkippedRowsAreNotCounted(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "bad.ndjson")
	data := "{\"a\":1}\nnot json\n{\"a\":2}\n"
	require.NoError(t, os.WriteFile(path, []byte(data), 0o600))

	p, err := streamio.ProfileFile(context.Background(), path,
		streamio.WithMaxRowErrors(5, nil), streamio.WithParallelWorkers(1))
	require.NoError(t, err)

	assert.Equal(t, int64(2), p.Records)
	assert.Equal(t, int64(1), p.RowsSkipped)
}

func TestProfileFile_EmptyFile(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "empty.ndjson")
	require.NoError(t, os.WriteFile(path, nil, 0o600))

	p, err := streamio.ProfileFile(context.Background(), path)
	require.NoError(t, err)
	assert.Zero(t, p.Records)
	assert.Empty(t, p.Columns)
}

func TestProfileFile_MissingAttributeIsEmpty(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "sparse.ndjson")
	data := "{\"a\":1,\"b\":\"x\"}\n{\"a\":2}\n{\"a\":3,\"b\":\"x\"}\n{\"a\":4}\n"
	require.NoError(t, os.WriteFile(path, []byte(data), 0o600))

	p, err := streamio.ProfileFile(context.Background(), path, streamio.WithParallelWorkers(1))
	require.NoError(t, err)

	assert.Equal(t, int64(4), p.Records)
	b := byName(p)["b"]
	assert.Equal(t, int64(2), b.NonEmpty)
	assert.InDelta(t, 50.0, b.Pct, 1e-9)
}

func TestProfileFile_CompressedAndMislabeledInput(t *testing.T) {
	t.Parallel()

	want, err := streamio.ProfileFile(context.Background(),
		writeTemp(t, "plain.ndjson", []byte(statsNDJSON)))
	require.NoError(t, err)

	// Same data gzipped under a name with no format extension at all.
	got, err := streamio.ProfileFile(context.Background(),
		writeTemp(t, "data.gz", gzipBytes(t, statsNDJSON)))
	require.NoError(t, err)
	assert.Equal(t, byName(want), byName(got))
	assert.Equal(t, want.Records, got.Records)

	// CSV contents under an NDJSON name.
	csv, err := streamio.ProfileFile(context.Background(),
		writeTemp(t, "data.ndjson", []byte("id,name\n1,ann\n2,\n")),
		streamio.WithCSVHasHeader(true))
	require.NoError(t, err)
	assert.Equal(t, int64(2), csv.Records)
	assert.Equal(t, int64(1), byName(csv)["name"].NonEmpty)
}

type typedParquetRow struct {
	Attributes map[string]string `parquet:"attributes"`
	Name       string            `parquet:"name"`
	TSMillis   int64             `parquet:"ts_millis,timestamp"`
	Day        int32             `parquet:"day,date"`
	Score      float64           `parquet:"score"`
}

// TestProfileFile_ParquetTemporalsAndMapsMatchTheirTextRendering checks typed Parquet columns are
// profiled under the text the converters would write, and map entries under dotted paths.
func TestProfileFile_ParquetTemporalsAndMapsMatchTheirTextRendering(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "typed.parquet")
	f, err := os.Create(path)
	require.NoError(t, err)
	w := parquetgo.NewGenericWriter[typedParquetRow](f)
	_, err = w.Write([]typedParquetRow{
		{Name: "a", TSMillis: 1_704_067_200_000, Day: 19723, Score: 1_000_000, Attributes: map[string]string{"k": "v"}},
		{Name: "b", TSMillis: 1_704_067_200_000, Day: 19723, Score: 1_000_000, Attributes: map[string]string{"k": "v"}},
	})
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())

	p, err := streamio.ProfileFile(context.Background(), path)
	require.NoError(t, err)

	got := byName(p)
	assert.Equal(t, "2024-01-01", got["day"].TopValues[0].Value)
	assert.Equal(t, "2024-01-01T00:00:00.000Z", got["ts_millis"].TopValues[0].Value)
	assert.Equal(t, "1000000", got["score"].TopValues[0].Value)
	assert.Equal(t, int64(2), got["attributes.k"].NonEmpty)
	assert.Equal(t, "v", got["attributes.k"].TopValues[0].Value)
}

// keepAll keeps every record. Configuring it rules column projection out, so a profile taken with
// it is the full-decode answer to compare a projected one against.
type keepAll struct{}

func (keepAll) Keep(record.Record) (bool, error) { return true, nil }

// TestProfileFile_ParquetColumnProjectionMatchesFullDecode checks that reading only the named
// Parquet columns profiles them exactly as reading every column does.
func TestProfileFile_ParquetColumnProjectionMatchesFullDecode(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "typed.parquet")
	f, err := os.Create(path)
	require.NoError(t, err)
	w := parquetgo.NewGenericWriter[typedParquetRow](f, parquetgo.MaxRowsPerRowGroup(2))
	rows := make([]typedParquetRow, 0, 7)
	for i := range 7 {
		rows = append(rows, typedParquetRow{
			Name: fmt.Sprintf("n%d", i%3), TSMillis: 1_704_067_200_000 + int64(i)*1000, Day: 19723 + int32(i%2),
			Score: float64(i % 4), Attributes: map[string]string{"k": strconv.Itoa(i % 2), "j": "w"},
		})
	}
	_, err = w.Write(rows)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())

	for _, columns := range [][]string{
		{"name"},
		{"score", "day"},
		{"attributes"},
		{"attributes.k"},
		{"name", "attributes.j", "missing"},
		{"missing"},
	} {
		t.Run(strings.Join(columns, ","), func(t *testing.T) {
			t.Parallel()

			keepEverything := func() (streamio.RowFilter, error) { return keepAll{}, nil }
			want, wantErr := streamio.ProfileFile(context.Background(), path,
				streamio.WithProfileColumns(columns...), streamio.WithRowFilter(keepEverything))
			require.NoError(t, wantErr)

			for _, workers := range []int{1, 3} {
				got, gotErr := streamio.ProfileFile(context.Background(), path,
					streamio.WithProfileColumns(columns...), streamio.WithParallelWorkers(workers))
				require.NoError(t, gotErr)
				assert.Equal(t, want.Records, got.Records)
				assert.ElementsMatch(t, want.Columns, got.Columns, "workers=%d", workers)
			}
		})
	}
}

func TestProfileFile_AllEmptyColumnIsReported(t *testing.T) {
	t.Parallel()

	path := writeTemp(t, "in.csv", []byte("a,b\n1,\n2,\n"))
	p, err := streamio.ProfileFile(context.Background(), path, streamio.WithCSVHasHeader(true))
	require.NoError(t, err)

	require.Len(t, p.Columns, 2)
	assert.Equal(t, "a", p.Columns[0].Name)
	assert.Equal(t, "b", p.Columns[1].Name)
	assert.Zero(t, p.Columns[1].NonEmpty)
}

func TestProfileFile_DuplicateHeaderNeverExceedsRecords(t *testing.T) {
	t.Parallel()

	path := writeTemp(t, "in.csv", []byte("a,a\n1,2\n3,4\n"))
	p, err := streamio.ProfileFile(context.Background(), path, streamio.WithCSVHasHeader(true))
	require.NoError(t, err)

	require.Len(t, p.Columns, 1)
	assert.Equal(t, int64(2), p.Records)
	assert.Equal(t, int64(2), p.Columns[0].NonEmpty)
	assert.InDelta(t, 100.0, p.Columns[0].Pct, 1e-9)
}

func TestProfileFile_ColumnFilterIncludesNestedEntries(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "typed.parquet")
	f, err := os.Create(path)
	require.NoError(t, err)
	w := parquetgo.NewGenericWriter[typedParquetRow](f)
	_, err = w.Write([]typedParquetRow{{Name: "a", Attributes: map[string]string{"k": "v", "j": "w"}}})
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())

	p, err := streamio.ProfileFile(context.Background(), path, streamio.WithProfileColumns("attributes"))
	require.NoError(t, err)

	got := byName(p)
	assert.Contains(t, got, "attributes.k")
	assert.Contains(t, got, "attributes.j")
	assert.NotContains(t, got, "name")
}

// TestProfileFile_DistinctCapIsGlobalToTheResult checks that how many workers share the file does
// not change which value wins once the limit is exceeded.
func TestProfileFile_DistinctCapKeepsTheDominantValueAtAnyWorkerCount(t *testing.T) {
	t.Parallel()

	var sb strings.Builder
	for i := range 3000 {
		fmt.Fprintf(&sb, "{\"k\":\"rare-%d\"}\n", i)
	}
	for range 6000 {
		sb.WriteString("{\"k\":\"HOT\"}\n")
	}
	path := writeTemp(t, "skew.ndjson", []byte(sb.String()))

	for _, workers := range []int{1, 4} {
		p, err := streamio.ProfileFile(context.Background(), path,
			streamio.WithProfileMaxDistinct(50),
			streamio.WithParallelWorkers(workers),
			streamio.WithChunkSize(16*1024))
		require.NoError(t, err)

		k := byName(p)["k"]
		assert.Equal(t, int64(9000), k.NonEmpty, "workers=%d", workers)
		assert.False(t, k.DistinctExact, "workers=%d", workers)
		require.NotEmpty(t, k.TopValues, "workers=%d", workers)
		assert.Equal(t, "HOT", k.TopValues[0].Value, "workers=%d", workers)
		assert.GreaterOrEqual(t, k.TopValues[0].Count, int64(6000), "workers=%d", workers)
	}
}

// TestProfileFile_ReportsProgress checks the progress hook ends on the full record count and never
// reports more bytes than the file holds.
func TestProfileFile_ReportsProgress(t *testing.T) {
	t.Parallel()

	var sb strings.Builder
	for i := range 5000 {
		fmt.Fprintf(&sb, "{\"id\":%d,\"name\":\"user-%d\"}\n", i, i%7)
	}
	path := writeTemp(t, "in.ndjson", []byte(sb.String()))
	size := int64(sb.Len())

	var mu sync.Mutex
	var calls int
	var lastRead, lastTotal, lastRecords int64
	_, err := streamio.ProfileFile(context.Background(), path,
		streamio.WithProfileProgress(func(read, total, records int64) {
			mu.Lock()
			defer mu.Unlock()
			calls++
			assert.LessOrEqual(t, read, total)
			lastRead, lastTotal, lastRecords = read, total, records
		}))
	require.NoError(t, err)

	mu.Lock()
	defer mu.Unlock()
	assert.GreaterOrEqual(t, calls, 1, "a final report is always made")
	assert.Equal(t, size, lastTotal)
	assert.Equal(t, int64(5000), lastRecords)
	assert.Positive(t, lastRead)
}

type wideParquetRow struct {
	Maybe *string `parquet:"maybe,optional"`
	Opt   *int64  `parquet:"opt,optional"`
	Word  string  `parquet:"word,dict"`
	Plain string  `parquet:"plain"`
	ID    int64   `parquet:"id"`
	TsMs  int64   `parquet:"ts_ms,timestamp(millisecond)"`
	TsUs  int64   `parquet:"ts_us,timestamp(microsecond)"`
	U64   uint64  `parquet:"u64"`
	F64   float64 `parquet:"f64"`
	Day   int32   `parquet:"day,date"`
	Small int32   `parquet:"small"`
	F32   float32 `parquet:"f32"`
	U8    uint8   `parquet:"u8"`
	Flag  bool    `parquet:"flag"`
}

// writeWideParquet writes rows covering every physical type the columnar path reads, with nulls,
// empty strings, signed zeros and NaNs, spread over several row groups.
func writeWideParquet(t *testing.T, rows int) string {
	t.Helper()

	words := []string{"alpha", "beta", "", "gamma", "delta"}
	floats := []float64{0, math.Copysign(0, -1), 1.5, -2.25, math.NaN(), math.Inf(1), 1e21, 0.1}
	data := make([]wideParquetRow, rows)
	for i := range data {
		r := wideParquetRow{
			ID: int64(i % 211), Small: int32(i%17 - 8), U8: uint8(i % 7), U64: uint64(i%5) << 62,
			F32: float32(floats[i%len(floats)]), F64: floats[i%len(floats)], Flag: i%3 == 0,
			Word: words[i%len(words)], Plain: fmt.Sprintf("p%d", i%13),
			Day: int32(19000 + i%9), TsMs: 1_704_067_200_000 + int64(i%6)*1000, TsUs: 1_704_067_200_000_000 + int64(i%4),
		}
		if i%5 != 0 {
			s := words[i%len(words)]
			r.Maybe = &s
		}
		if i%4 != 0 {
			v := int64(i % 9)
			r.Opt = &v
		}
		data[i] = r
	}

	path := filepath.Join(t.TempDir(), "wide.parquet")
	f, err := os.Create(path)
	require.NoError(t, err)
	w := parquetgo.NewGenericWriter[wideParquetRow](f, parquetgo.MaxRowsPerRowGroup(700))
	_, err = w.Write(data)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())
	return path
}

// TestProfileFile_ParquetColumnarMatchesRecords checks the column-wise path gives exactly the
// profile the record path does, for every physical type, null, empty string and signed zero.
func TestProfileFile_ParquetColumnarMatchesRecords(t *testing.T) {
	t.Parallel()

	path := writeWideParquet(t, 2500)
	// A filter needs records, so it keeps the run on the record path.
	keepEverything := func() (streamio.RowFilter, error) { return keepAll{}, nil }

	want, err := streamio.ProfileFile(context.Background(), path, streamio.WithRowFilter(keepEverything))
	require.NoError(t, err)
	require.Len(t, want.Columns, 14)

	for _, workers := range []int{1, 3} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			t.Parallel()

			got, gotErr := streamio.ProfileFile(context.Background(), path, streamio.WithParallelWorkers(workers))
			require.NoError(t, gotErr)

			assert.Equal(t, want.Records, got.Records)
			assert.ElementsMatch(t, want.Columns, got.Columns)
		})
	}
}

//nolint:govet // The field order is the file's column order.
type pagedParquetRow struct {
	DictString *string  `parquet:"dict_string,optional,dict"`
	DictInt    int64    `parquet:"dict_int,dict"`
	DictFloat  float64  `parquet:"dict_float,dict"`
	Fixed      [4]byte  `parquet:"fixed"`
	FixedDict  [4]byte  `parquet:"fixed_dict,dict"`
	AllNull    *int64   `parquet:"all_null,optional"`
	Skew       string   `parquet:"skew,dict"`
	OptFloat   *float32 `parquet:"opt_float,optional"`
}

// writePagedParquet writes rows with tiny pages and row groups, so each column chunk holds several
// pages (and a dictionary that falls back to plain), plus nulls, fixed-width byte arrays and a column
// of nothing but nulls.
func writePagedParquet(t *testing.T, rows int) string {
	t.Helper()

	data := make([]pagedParquetRow, rows)
	for i := range data {
		r := pagedParquetRow{
			DictInt: int64(i%37) - 10, DictFloat: float64(i%11) / 4,
			Fixed: [4]byte{byte(i % 5), 1, 2, 3}, FixedDict: [4]byte{byte(i % 3), 0, 0, byte(i % 2)},
			Skew: "HOT",
		}
		if i%7 == 0 {
			r.Skew = fmt.Sprintf("rare-%d", i)
		}
		if i%4 != 0 {
			s := fmt.Sprintf("s%d", i%900)
			r.DictString = &s
		}
		if i%3 != 0 {
			f := float32(i%13) / 8
			r.OptFloat = &f
		}
		data[i] = r
	}

	path := filepath.Join(t.TempDir(), "paged.parquet")
	f, err := os.Create(path)
	require.NoError(t, err)
	w := parquetgo.NewGenericWriter[pagedParquetRow](f,
		parquetgo.MaxRowsPerRowGroup(1500), parquetgo.PageBufferSize(512))
	_, err = w.Write(data)
	require.NoError(t, err)
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())
	return path
}

// TestProfileFile_ParquetColumnarMatchesRecordsAcrossPagesAndDictionaries covers dictionary and
// fixed-width columns, nulls, a column with no values, and chunks of many small pages.
func TestProfileFile_ParquetColumnarMatchesRecordsAcrossPagesAndDictionaries(t *testing.T) {
	t.Parallel()

	path := writePagedParquet(t, 9000)
	keepEverything := func() (streamio.RowFilter, error) { return keepAll{}, nil }

	want, err := streamio.ProfileFile(context.Background(), path, streamio.WithRowFilter(keepEverything))
	require.NoError(t, err)

	for _, workers := range []int{1, 4} {
		t.Run(fmt.Sprintf("workers=%d", workers), func(t *testing.T) {
			t.Parallel()

			got, gotErr := streamio.ProfileFile(context.Background(), path, streamio.WithParallelWorkers(workers))
			require.NoError(t, gotErr)

			assert.Equal(t, want.Records, got.Records)
			assert.ElementsMatch(t, want.Columns, got.Columns)
		})
	}
}

// TestProfileFile_ParquetColumnarKeepsTheBoundsOnceSaturated checks that weighted dictionary counts
// fed into a full counter still keep the dominant value and honest error bounds.
func TestProfileFile_ParquetColumnarKeepsTheBoundsOnceSaturated(t *testing.T) {
	t.Parallel()

	path := writePagedParquet(t, 9000)
	hot := int64(9000 - (9000+6)/7)

	for _, workers := range []int{1, 4} {
		got, err := streamio.ProfileFile(context.Background(), path,
			streamio.WithProfileMaxDistinct(20), streamio.WithParallelWorkers(workers))
		require.NoError(t, err)

		skew := byName(got)["skew"]
		assert.Equal(t, int64(9000), skew.NonEmpty, "workers=%d", workers)
		assert.False(t, skew.DistinctExact, "workers=%d", workers)
		require.NotEmpty(t, skew.TopValues)
		assert.Equal(t, "HOT", skew.TopValues[0].Value, "workers=%d", workers)
		assert.GreaterOrEqual(t, skew.TopValues[0].Count, hot, "workers=%d", workers)
		assert.LessOrEqual(t, skew.TopValues[0].Count-skew.TopValues[0].MaxError, hot, "workers=%d", workers)
	}
}

// TestProfileFile_ParquetWithNoRows checks an empty file profiles as empty rather than failing.
func TestProfileFile_ParquetWithNoRows(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "empty.parquet")
	f, err := os.Create(path)
	require.NoError(t, err)
	w := parquetgo.NewGenericWriter[pagedParquetRow](f)
	require.NoError(t, w.Close())
	require.NoError(t, f.Close())

	got, err := streamio.ProfileFile(context.Background(), path)

	require.NoError(t, err)
	assert.Zero(t, got.Records)
}
