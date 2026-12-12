package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/AlexAslan/streamio"
	"github.com/AlexAslan/streamio/internal/options"
)

const statsCLIFixture = "id,country,note\n1,US,a\n2,US,\n3,GR,b\n4,,c\n"

func writeStatsFixture(t *testing.T) string {
	t.Helper()

	path := filepath.Join(t.TempDir(), "in.csv")
	if err := os.WriteFile(path, []byte(statsCLIFixture), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestBuildStatsOptions_WorkersDefaultToOnePerCPU pins that stats reads in parallel unless told
// otherwise, and that an explicit count wins.
func TestBuildStatsOptions_WorkersDefaultToOnePerCPU(t *testing.T) {
	t.Parallel()

	in := writeStatsFixture(t)
	workersFor := func(requested int) int {
		opts, err := buildStatsOptions(statsFlags{in: in, top: 10, workers: requested, output: outputTable})
		if err != nil {
			t.Fatal(err)
		}
		return options.New(opts...).Run.Workers
	}

	if got, want := workersFor(0), runtime.GOMAXPROCS(0); got != want {
		t.Errorf("default workers = %d, want %d", got, want)
	}
	if got := workersFor(3); got != 3 {
		t.Errorf("explicit workers = %d, want 3", got)
	}
}

func TestRunStats_Table(t *testing.T) {
	var out bytes.Buffer
	err := runStats(context.Background(), &out, statsFlags{
		in: writeStatsFixture(t), output: "table", top: 5, csvHasHeader: true, maxValueWidth: 40,
	})
	if err != nil {
		t.Fatalf("runStats: %v", err)
	}

	got := out.String()
	for _, want := range []string{
		"records:", "4",
		"ATTRIBUTE", "NON-EMPTY",
		"country", "75.0%",
		"top values of country:",
		"US", "50.0%",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("table output missing %q:\n%s", want, got)
		}
	}
}

func TestRunStats_JSON(t *testing.T) {
	var out bytes.Buffer
	err := runStats(context.Background(), &out, statsFlags{
		in: writeStatsFixture(t), output: "json", top: 1, csvHasHeader: true, columns: []string{"country"},
	})
	if err != nil {
		t.Fatalf("runStats: %v", err)
	}

	var got struct {
		Columns []struct {
			Name      string `json:"name"`
			TopValues []struct {
				Value string `json:"value"`
				Count int64  `json:"count"`
			} `json:"top_values"`
			NonEmpty int64 `json:"non_empty"`
		} `json:"columns"`
		Records int64 `json:"records"`
	}
	if decodeErr := json.Unmarshal(out.Bytes(), &got); decodeErr != nil {
		t.Fatalf("decoding output: %v\n%s", decodeErr, out.String())
	}

	if got.Records != 4 {
		t.Errorf("records = %d, want 4", got.Records)
	}
	if len(got.Columns) != 1 || got.Columns[0].Name != "country" {
		t.Fatalf("columns = %+v, want only country", got.Columns)
	}
	c := got.Columns[0]
	if c.NonEmpty != 3 {
		t.Errorf("non_empty = %d, want 3", c.NonEmpty)
	}
	if len(c.TopValues) != 1 || c.TopValues[0].Value != "US" || c.TopValues[0].Count != 2 {
		t.Errorf("top_values = %+v, want [US x2]", c.TopValues)
	}
}

func TestRunStats_RejectsBadFlags(t *testing.T) {
	in := writeStatsFixture(t)

	var out bytes.Buffer
	err := runStats(context.Background(), &out, statsFlags{in: in, output: "yaml"})
	if !errors.Is(err, errUnknownStatsOutput) {
		t.Errorf("--output yaml: err = %v, want errUnknownStatsOutput", err)
	}

	for _, top := range []int{-1, 0} {
		err = runStats(context.Background(), &out, statsFlags{in: in, output: "table", top: top})
		if !errors.Is(err, errInvalidTop) {
			t.Errorf("--top %d: err = %v, want errInvalidTop", top, err)
		}
	}

	err = runStats(context.Background(), &out, statsFlags{in: in, output: "table", inFormat: "xml"})
	if !errors.Is(err, errUnknownFormat) {
		t.Errorf("--in-format xml: err = %v, want errUnknownFormat", err)
	}
}

func TestTruncate(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want string
		n    int
	}{
		{"short", "short", 10},
		{"exactlyten", "exactlyten", 10},
		{"abcdefghijk", "abcdefghi…", 10},
		//nolint:gosmopolitan // Deliberately non-ASCII: truncation must count characters, not bytes.
		{"日本語日本語", "日本…", 3},
		{"anything", "anything", 0},
	} {
		if got := truncate(tc.in, tc.n); got != tc.want {
			t.Errorf("truncate(%q, %d) = %q, want %q", tc.in, tc.n, got, tc.want)
		}
	}
}

func TestRunStats_GzippedAndMislabeledInput(t *testing.T) {
	dir := t.TempDir()

	var zipped bytes.Buffer
	zw := gzip.NewWriter(&zipped)
	if _, err := zw.Write([]byte(statsCLIFixture)); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	// CSV, gzipped, under a name that suggests neither.
	in := filepath.Join(dir, "data.bin")
	if err := os.WriteFile(in, zipped.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	err := runStats(context.Background(), &out, statsFlags{
		in: in, output: "table", top: 3, csvHasHeader: true, maxValueWidth: 40,
	})
	if err != nil {
		t.Fatalf("runStats: %v", err)
	}
	if !strings.Contains(out.String(), "75.0%") {
		t.Errorf("table output missing the country fill rate:\n%s", out.String())
	}
}

func TestDisplay(t *testing.T) {
	for _, tc := range []struct {
		in    string
		want  string
		width int
	}{
		{"plain", "plain", 40},
		{"has\ttab", `"has\ttab"`, 40},
		{"two\nlines", `"two\nlines"`, 40},
		{"   ", `"   "`, 40},
		{"\xff\x00", `"\xff\x00"`, 40},
		{"", "", 40},
		{"abcdefghijklmnop", "abcdefgh…", 9},
	} {
		if got := display(tc.in, tc.width); got != tc.want {
			t.Errorf("display(%q, %d) = %q, want %q", tc.in, tc.width, got, tc.want)
		}
	}
}

func TestFormatPct(t *testing.T) {
	for in, want := range map[float64]string{0: "0.0%", 0.01: "<0.1%", 0.05: "0.1%", 50: "50.0%", 100: "100.0%"} {
		if got := formatPct(in); got != want {
			t.Errorf("formatPct(%v) = %q, want %q", in, got, want)
		}
	}
}

func TestMissingColumns(t *testing.T) {
	prof := streamio.Profile{Columns: []streamio.ColumnStats{{Name: "id"}, {Name: "attrs.k"}}}

	got := missingColumns([]string{"id", "attrs", "nope", "att"}, prof)
	if len(got) != 2 || got[0] != "nope" || got[1] != "att" {
		t.Errorf("missingColumns = %v, want [nope att]", got)
	}
}

func TestRunStats_TableKeepsRowsIntactForAwkwardValues(t *testing.T) {
	path := filepath.Join(t.TempDir(), "awkward.ndjson")
	data := "{\"v\":\"x\\ty\\nz\"}\n{\"v\":\"x\\ty\\nz\"}\n"
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	err := runStats(context.Background(), &out, statsFlags{in: path, output: "table", top: 5, maxValueWidth: 40})
	if err != nil {
		t.Fatalf("runStats: %v", err)
	}
	if !strings.Contains(out.String(), `"x\ty\nz"`) {
		t.Errorf("value not shown quoted on one line:\n%s", out.String())
	}
}

func TestRunStats_ReportsAllEmptyColumn(t *testing.T) {
	path := filepath.Join(t.TempDir(), "in.csv")
	if err := os.WriteFile(path, []byte("a,b\n1,\n2,\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	err := runStats(context.Background(), &out, statsFlags{
		in: path, output: "table", top: 5, csvHasHeader: true, maxValueWidth: 40,
	})
	if err != nil {
		t.Fatalf("runStats: %v", err)
	}
	if !strings.Contains(out.String(), "b ") || !strings.Contains(out.String(), "0.0%") {
		t.Errorf("all-empty column b missing from output:\n%s", out.String())
	}
}
