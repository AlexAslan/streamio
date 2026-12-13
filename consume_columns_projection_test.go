package streamio_test

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio"
)

// columnNames returns the names of the columns each of rows holds, sorted by first sight.
func columnNames(rows []string) map[string]bool {
	seen := map[string]bool{}
	for _, r := range rows {
		for _, part := range strings.Split(r, ";") {
			if name, _, ok := strings.Cut(part, "="); ok && name != "" {
				seen[name] = true
			}
		}
	}
	return seen
}

// readBoth reads path as records and as column batches with opts, and returns what each delivered.
func readBoth(t *testing.T, path string, opts ...streamio.Option) ([]string, []string) {
	t.Helper()

	var mu sync.Mutex
	var records, columns []string
	_, err := streamio.ConsumeFile(context.Background(), path, func() (streamio.RecordConsumer, error) {
		return recordsCollector{&mu, &records}, nil
	}, opts...)
	require.NoError(t, err)
	err = streamio.ConsumeColumns(context.Background(), path, func() (streamio.ColumnConsumer, error) {
		return batchCollector{&mu, &columns}, nil
	}, opts...)
	require.NoError(t, err)
	return records, columns
}

func TestWithColumns_Parquet(t *testing.T) {
	path := writeColumnsFile(t, 500, 100)

	records, columns := readBoth(t, path, streamio.WithColumns("msg", "svc", "time"))

	require.Len(t, columns, 500)
	assert.Equal(t, map[string]bool{"msg": true, "svc": true, "time": true}, columnNames(columns))
	assert.ElementsMatch(t, records, columns)
}

func TestWithColumns_Arrow(t *testing.T) {
	path := writeArrowMapsFile(t, 300, 100, arrow.BinaryTypes.String)

	records, columns := readBoth(t, path, streamio.WithColumns("msg", "id"))

	require.Len(t, columns, 300)
	assert.Equal(t, map[string]bool{"msg": true, "id": true}, columnNames(columns))
	assert.ElementsMatch(t, records, columns)
}

// TestWithColumns_ArrowSkipsAColumnTheColumnPathCannotRead checks that leaving out a map of
// integers, which would send the file to the record path, lets it be read column by column.
func TestWithColumns_ArrowSkipsAColumnTheColumnPathCannotRead(t *testing.T) {
	path := writeArrowMapsFile(t, 50, 50, arrow.PrimitiveTypes.Int64)

	err := streamio.ConsumeColumns(context.Background(), path, func() (streamio.ColumnConsumer, error) {
		return batchCollector{&sync.Mutex{}, &[]string{}}, nil
	})
	require.ErrorIs(t, err, streamio.ErrNotColumnar)

	_, columns := readBoth(t, path, streamio.WithColumns("id", "msg"))
	assert.Len(t, columns, 50)
}

func TestWithColumns_NamingAMapEntrySelectsTheMap(t *testing.T) {
	path := writeArrowMapsFile(t, 40, 40, arrow.BinaryTypes.String)

	_, columns := readBoth(t, path, streamio.WithColumns("attrs.k1"))

	assert.Equal(t, map[string]bool{"attrs": true}, columnNames(columns))
}
