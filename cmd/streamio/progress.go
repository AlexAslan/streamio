package main

import (
	"fmt"
	"io"
	"strings"
	"time"
)

// progressPrinter writes a one-line, self-overwriting progress report.
type progressPrinter struct {
	w     io.Writer
	start time.Time
	// width is the longest line written so far, so a shorter one can blank out the rest.
	width int
	now   func() time.Time
}

func newProgressPrinter(w io.Writer) *progressPrinter {
	return &progressPrinter{w: w, now: time.Now, start: time.Now()}
}

// report prints how far a run has got: the share of the input read, the record rate and the time
// left, estimated from the share read so far.
func (p *progressPrinter) report(bytesRead, totalBytes, records int64) {
	elapsed := p.now().Sub(p.start)

	line := fmt.Sprintf("%d records", records)
	if totalBytes > 0 && bytesRead > 0 {
		share := float64(bytesRead) / float64(totalBytes)
		line = fmt.Sprintf("%5.1f%% of %s, %s", share*100, formatByteCount(totalBytes), line)
		if elapsed > 0 {
			line += fmt.Sprintf(", %s rows/s", formatCount(float64(records)/elapsed.Seconds()))
		}
		if share < 1 && elapsed > time.Second {
			eta := time.Duration(float64(elapsed) * (1 - share) / share)
			line += ", ETA " + eta.Round(time.Second).String()
		}
	}

	p.width = max(p.width, len(line))
	fmt.Fprintf(p.w, "\r%-*s", p.width, line)
}

// finish clears the progress line.
func (p *progressPrinter) finish() {
	if p.width > 0 {
		fmt.Fprintf(p.w, "\r%s\r", strings.Repeat(" ", p.width))
	}
}

// formatByteCount renders n with a binary unit.
func formatByteCount(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	value, exp := float64(n), 0
	for value >= unit && exp < 4 {
		value /= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", value, "KMGT"[exp-1])
}

// formatCount renders a rate with a metric suffix.
func formatCount(v float64) string {
	switch {
	case v >= 1e9:
		return fmt.Sprintf("%.1fG", v/1e9)
	case v >= 1e6:
		return fmt.Sprintf("%.1fM", v/1e6)
	case v >= 1e3:
		return fmt.Sprintf("%.1fk", v/1e3)
	default:
		return fmt.Sprintf("%.0f", v)
	}
}
