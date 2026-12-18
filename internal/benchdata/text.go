package benchdata

import (
	"bytes"
	"fmt"
)

// Format is a file format a benchmark fixture can be written in.
type Format string

// The formats File can write. Every one holds the same logical rows (see LogLines), so benchmarks across formats
// read the same data.
const (
	NDJSON  Format = "ndjson"
	CSV     Format = "csv"
	TSV     Format = "tsv"
	Parquet Format = "parquet"
	Arrow   Format = "arrow"
)

// Formats lists every Format, in the order the format matrix reports them.
func Formats() []Format { return []Format{NDJSON, CSV, TSV, Parquet, Arrow} }

// Ext is the file extension for f, dot included.
func (f Format) Ext() string { return "." + string(f) }

// The cardinality of the host, route and score columns in LogLines.
const (
	hosts  = 97
	routes = 1000
	scores = 100
)

// LogLines returns rows log-shaped rows as NDJSON, CSV or TSV (the last two with a header row). Any other format
// panics, since Parquet and Arrow are binary.
func LogLines(rows int, f Format) string {
	var header, row string
	switch f {
	case CSV:
		header = "id,level,host,message,score\n"
		row = "%d,info,host-%d,\"request %d served from cache, route /api/v1/items/%d\",%d.5\n"
	case TSV:
		header = "id\tlevel\thost\tmessage\tscore\n"
		row = "%d\tinfo\thost-%d\trequest %d served from cache, route /api/v1/items/%d\t%d.5\n"
	case NDJSON:
		row = `{"id":%d,"level":"info","host":"host-%d","message":"request %d served from cache, route /api/v1/items/%d",` +
			`"score":%d.5}` + "\n"
	case Parquet, Arrow:
		panic("benchdata: " + string(f) + " is not a text format")
	}

	var sb bytes.Buffer
	sb.WriteString(header)
	for i := range rows {
		fmt.Fprintf(&sb, row, i, i%hosts, i, i%routes, i%scores)
	}
	return sb.String()
}
