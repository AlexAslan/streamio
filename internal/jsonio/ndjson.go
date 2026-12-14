package jsonio

import (
	"io"
	"sync/atomic"

	"github.com/AlexAslan/streamio/internal/options"
)

// sharedState is read-only once built (aside from its atomics) and shared by every decode worker.
type sharedState struct {
	f         io.ReaderAt
	name      string
	size      int64
	nextChunk atomic.Int64

	readBufferSize int
	batchSize      int
	chunkSize      int
}

// openShared builds the state every decode worker shares, reading directly from src: every worker
// reads its chunk straight from src.Reader through an io.SectionReader.
func openShared(cfg options.Config, src options.Source) *sharedState {
	if cfg.Logger != nil {
		cfg.Logger.Printf("ndjson file %s, size: %d bytes", src.Name, src.Size)
	}

	chunkSize := cfg.ChunkSizeFor(src.Size)
	return &sharedState{
		f:    src.Reader,
		name: src.Name,
		size: src.Size,
		// A buffer larger than a chunk is never filled, and every worker holds one.
		readBufferSize: min(cfg.Run.ReadBufferSize, chunkSize),
		batchSize:      cfg.Run.BatchSize,
		chunkSize:      chunkSize,
	}
}
