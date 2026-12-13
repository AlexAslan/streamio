package main

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func TestProgressPrinter_ReportsShareRateAndETA(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer
	p := newProgressPrinter(&out)
	base := time.Now()
	p.start = base
	p.now = func() time.Time { return base.Add(10 * time.Second) }

	p.report(250<<20, 1000<<20, 5_000_000)

	got := out.String()
	for _, want := range []string{"\r", " 25.0% of 1000.0 MiB", "5000000 records", "500.0k rows/s", "ETA 30s"} {
		if !strings.Contains(got, want) {
			t.Errorf("output %q does not contain %q", got, want)
		}
	}
}

func TestProgressPrinter_FinishBlanksTheLine(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer
	p := newProgressPrinter(&out)
	p.report(1, 100, 7)
	out.Reset()

	p.finish()

	if got := out.String(); strings.Trim(got, "\r ") != "" || !strings.HasPrefix(got, "\r") {
		t.Errorf("finish wrote %q, want only a carriage return and blanks", got)
	}
}

func TestProgressPrinter_UnknownSizeStillCountsRecords(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer
	p := newProgressPrinter(&out)
	p.report(0, 0, 42)

	if got := out.String(); !strings.Contains(got, "42 records") || strings.Contains(got, "%") {
		t.Errorf("output %q should show only the record count", got)
	}
}
