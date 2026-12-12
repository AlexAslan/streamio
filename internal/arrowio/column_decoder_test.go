package arrowio_test

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/internal/arrowio"
	"github.com/AlexAslan/streamio/internal/formatio"
)

func TestColumnDecoder_SplitReadsEveryBatchOnce(t *testing.T) {
	t.Parallel()

	path := writeArrowFile(t, 1000, 5)
	dec, err := arrowio.NewColumnDecoder(newConfig(100, 1), openSource(t, path))
	require.NoError(t, err)

	splittable, ok := dec.(formatio.SplittableColumnDecoder)
	require.True(t, ok)
	decoders := splittable.Split(3)
	require.Len(t, decoders, 3)

	var total int64
	columns := map[string]int{}
	for _, d := range decoders {
		for {
			n, nextErr := d.NextUnit(context.Background(), func(c formatio.Column) error {
				columns[c.Name]++
				return nil
			})
			if errors.Is(nextErr, io.EOF) {
				break
			}
			require.NoError(t, nextErr)
			total += n
		}
	}

	assert.Equal(t, int64(1000), total)
	assert.Equal(t, map[string]int{"id": 5, "label": 5}, columns)
}
