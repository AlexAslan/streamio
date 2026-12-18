package benchdata

import (
	"bytes"
	"fmt"
)

// The cardinality of the host, route and score columns in LogLines.
const (
	hosts  = 97
	routes = 1000
	scores = 100
)

// LogLines returns rows log-shaped rows as NDJSON, or as CSV with a header row when csv is set.
func LogLines(rows int, csv bool) string {
	var sb bytes.Buffer
	if csv {
		sb.WriteString("id,level,host,message,score\n")
	}
	for i := range rows {
		if csv {
			fmt.Fprintf(&sb, "%d,info,host-%d,\"request %d served from cache, route /api/v1/items/%d\",%d.5\n",
				i, i%hosts, i, i%routes, i%scores)
			continue
		}
		fmt.Fprintf(&sb,
			"{\"id\":%d,\"level\":\"info\",\"host\":\"host-%d\","+
				"\"message\":\"request %d served from cache, route /api/v1/items/%d\",\"score\":%d.5}\n",
			i, i%hosts, i, i%routes, i%scores)
	}
	return sb.String()
}
