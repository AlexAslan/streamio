package rangeio_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/AlexAslan/streamio/rangeio"
)

func readRange(t *testing.T, r *rangeio.ReaderAt, off int64, n int) {
	t.Helper()

	buf := make([]byte, n)
	got, err := r.ReadAt(buf, off)
	require.NoError(t, err)
	require.Equal(t, n, got)
}

func fetchedBlocks(f *fakeObject) map[int64]bool {
	blocks := map[int64]bool{}
	for _, rg := range f.recorded() {
		blocks[rg[0]/100] = true
	}
	return blocks
}

func TestReaderAt_ReadAheadFollowsASequentialStream(t *testing.T) {
	t.Parallel()

	f := newFake(testData(1000))
	r := openFake(t, f, rangeio.WithBlockSize(100), rangeio.WithReadAhead(2), rangeio.WithCacheBlocks(16))

	readRange(t, r, 0, 100) // a new stream: nothing to prefetch yet
	assert.Equal(t, map[int64]bool{0: true}, fetchedBlocks(f))

	readRange(t, r, 100, 100) // continues where the last read ended
	require.Eventually(t, func() bool {
		got := fetchedBlocks(f)
		return got[2] && got[3]
	}, 5*time.Second, time.Millisecond, "blocks 2 and 3 are prefetched after the continuation")

	hitsBefore := r.Stats().CacheHits
	readRange(t, r, 200, 100)
	assert.Greater(t, r.Stats().CacheHits, hitsBefore, "the prefetched block serves the next read")
}

func TestReaderAt_ReadAheadSeesStreamsAmongInterleavedReaders(t *testing.T) {
	t.Parallel()

	f := newFake(testData(4000))
	r := openFake(t, f, rangeio.WithBlockSize(100), rangeio.WithReadAhead(1), rangeio.WithCacheBlocks(32),
		rangeio.WithWorkers(4))

	// Four streams advance in turn, so the last read's end is never the next read's start.
	starts := []int64{0, 1000, 2000, 3000}
	for step := range 2 {
		for _, s := range starts {
			readRange(t, r, s+int64(step)*100, 100)
		}
	}

	require.Eventually(t, func() bool {
		got := fetchedBlocks(f)
		return got[2] && got[12] && got[22] && got[32]
	}, 5*time.Second, time.Millisecond, "every stream is recognised and prefetched")
}

func TestReaderAt_NoReadAheadForScatteredReads(t *testing.T) {
	t.Parallel()

	f := newFake(testData(2000))
	r := openFake(t, f, rangeio.WithBlockSize(100), rangeio.WithReadAhead(2))

	for _, off := range []int64{1500, 300, 900, 100, 1100} {
		readRange(t, r, off, 50)
	}
	assert.Equal(t, int64(5), f.requests.Load())
}

func TestReaderAt_ReadAheadOff(t *testing.T) {
	t.Parallel()

	f := newFake(testData(1000))
	r := openFake(t, f, rangeio.WithBlockSize(100), rangeio.WithReadAhead(0))

	readRange(t, r, 0, 100)
	readRange(t, r, 100, 100)
	readRange(t, r, 200, 100)
	assert.Equal(t, int64(3), f.requests.Load())
}

func TestReaderAt_ReadAheadStopsAtTheEndOfTheObject(t *testing.T) {
	t.Parallel()

	f := newFake(testData(250))
	r := openFake(t, f, rangeio.WithBlockSize(100), rangeio.WithReadAhead(4))

	readRange(t, r, 0, 100)
	readRange(t, r, 100, 100)
	require.Eventually(t, func() bool { return fetchedBlocks(f)[2] }, 5*time.Second, time.Millisecond)
	assert.Zero(t, f.violations.Load())
	assert.Len(t, fetchedBlocks(f), 3)
}

func TestReaderAt_ReadAheadIsBounded(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		f := newFake(testData(10_000))
		r := openFake(t, f, rangeio.WithBlockSize(100), rangeio.WithReadAhead(3), rangeio.WithWorkers(1),
			rangeio.WithCacheBlocks(64))

		readRange(t, r, 0, 100)
		readRange(t, r, 100, 100) // continuation: blocks 2, 3 and 4 are prefetched

		synctest.Wait()
		time.Sleep(50 * time.Millisecond) // virtual time: any further prefetch would have started by now
		synctest.Wait()
		assert.Equal(t, int64(5), f.requests.Load(), "two reads plus a window of three, and nothing beyond it")
	})
}
