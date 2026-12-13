// Package parquetio supplies streamio's Parquet capabilities: raw row-group passthrough, decoding
// into canonical records, and encoding records back into Parquet documents.
package parquetio

import (
	"slices"
	"sync/atomic"

	parquetgo "github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/format"

	"github.com/AlexAslan/streamio/internal/options"
)

type columnMeta struct {
	logicalType *format.LogicalType
	kind        parquetgo.Kind
	repeated    bool
	optional    bool
	// maxRep and maxDef are the leaf's deepest repetition and definition levels.
	maxRep, maxDef int
}

// sharedState is read-only once built and shared by every decode worker.
type sharedState struct {
	readerSlots chan struct{}
	leafPaths   [][]string
	columnMeta  []columnMeta
	rowGroups   []parquetgo.RowGroup
	readSchema  *parquetgo.Schema
	// chunkIndex maps each leaf of the (possibly projected) schema to its column chunk in the file.
	chunkIndex   []int
	mapOrder     []string
	nextRowGroup atomic.Int64

	batchSize int
}

// openShared walks src's schema once to build the state every decode worker shares. src.Reader must
// stay open for as long as the state is used: the row groups read their column chunks straight
// from it.
func openShared(cfg options.Config, src options.Source) (*sharedState, error) {
	pf, err := parquetgo.OpenFile(src.Reader, src.Size)
	if err != nil {
		return nil, err
	}

	schema := pf.Schema()
	fileLeaves := schema.Columns()
	readSchema := projectSchema(schema, cfg.Parquet.Columns)
	if readSchema != nil {
		schema = readSchema
	}
	leafPaths := schema.Columns()
	s := &sharedState{
		readSchema:  readSchema,
		chunkIndex:  chunkIndexes(fileLeaves, leafPaths),
		leafPaths:   leafPaths,
		columnMeta:  buildColumnMeta(schema, leafPaths),
		mapOrder:    mapFieldOrder(leafPaths),
		readerSlots: make(chan struct{}, cfg.Parquet.MaxOpenReaders),
		rowGroups:   pf.RowGroups(),
		batchSize:   cfg.Run.BatchSize,
	}

	if cfg.Logger != nil {
		msg := "parquet file %s: %d row groups, %d rows total, size: %d bytes"
		cfg.Logger.Printf(msg, src.Name, len(s.rowGroups), pf.NumRows(), src.Size)
	}

	return s, nil
}

// chunkIndexes finds each of leaves among fileLeaves, so a projected schema's leaf can be read from
// the file's column chunk.
func chunkIndexes(fileLeaves, leaves [][]string) []int {
	idx := make([]int, len(leaves))
	for i, path := range leaves {
		idx[i] = slices.IndexFunc(fileLeaves, func(p []string) bool { return slices.Equal(p, path) })
	}
	return idx
}
