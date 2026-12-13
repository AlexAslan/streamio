package parquetio

import (
	"testing"

	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

//nolint:govet // The field order is the file's column order, which the tests assert.
type projectionRow struct {
	Zeta  string            `parquet:"zeta"`
	Alpha int64             `parquet:"alpha"`
	Attrs map[string]string `parquet:"attrs"`
	Dots  string            `parquet:"a.b"`
}

func fieldNames(s *parquetgo.Schema) []string {
	names := make([]string, 0, len(s.Fields()))
	for _, f := range s.Fields() {
		names = append(names, f.Name())
	}
	return names
}

func TestProjectSchema(t *testing.T) {
	t.Parallel()

	schema := parquetgo.SchemaOf(projectionRow{})
	inOrder := func(keep ...string) []string {
		var out []string
		for _, name := range fieldNames(schema) {
			for _, k := range keep {
				if k == name {
					out = append(out, name)
				}
			}
		}
		return out
	}

	tests := []struct {
		name  string
		names []string
		want  []string // nil: nothing to narrow
	}{
		{name: "no names"},
		{name: "nothing matches", names: []string{"missing"}},
		{name: "everything selected", names: []string{"zeta", "alpha", "attrs", "a.b"}},
		{name: "one column", names: []string{"alpha"}, want: []string{"alpha"}},
		{name: "a map key selects its map", names: []string{"attrs.region"}, want: []string{"attrs"}},
		{name: "schema order wins over argument order", names: []string{"zeta", "alpha"}, want: inOrder("zeta", "alpha")},
		{name: "a dotted column named exactly", names: []string{"a.b"}, want: []string{"a.b"}},
		{name: "the parent of a dotted column", names: []string{"a"}, want: []string{"a.b"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := projectSchema(schema, tt.names)
			if tt.want == nil {
				assert.Nil(t, got)
				return
			}
			require.NotNil(t, got)
			assert.Equal(t, tt.want, fieldNames(got))
		})
	}
}
