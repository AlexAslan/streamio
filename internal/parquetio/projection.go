package parquetio

import (
	"strings"

	parquetgo "github.com/parquet-go/parquet-go"
)

// projectedRoot is a schema root that keeps only some of the original's fields, in their original
// order.
type projectedRoot struct {
	parquetgo.Node
	fields []parquetgo.Field
}

// Fields returns the kept fields.
func (r projectedRoot) Fields() []parquetgo.Field {
	return r.fields
}

// projectSchema returns schema narrowed to the top-level fields names select, or nil when there is
// nothing to narrow: no names, no field selected, or every field selected.
//
// A name selects a field when it equals the field, falls under it (a Map column's entry, written
// "attributes.region"), or is a prefix the field's own dotted name falls under. Fields keep their
// file order, which a parquetgo.Group would not: it sorts by name, and the order shows up in output.
func projectSchema(schema *parquetgo.Schema, names []string) *parquetgo.Schema {
	if len(names) == 0 {
		return nil
	}

	all := schema.Fields()
	kept := make([]parquetgo.Field, 0, len(names))
	for _, f := range all {
		if selects(names, f.Name()) {
			kept = append(kept, f)
		}
	}
	if len(kept) == 0 || len(kept) == len(all) {
		return nil
	}

	return parquetgo.NewSchema(schema.Name(), projectedRoot{Node: schema, fields: kept})
}

// selects reports whether any of names selects the top-level field.
func selects(names []string, field string) bool {
	for _, n := range names {
		if n == field || strings.HasPrefix(n, field+".") || strings.HasPrefix(field, n+".") {
			return true
		}
	}
	return false
}
