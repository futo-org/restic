package repository

import (
	"context"
	"fmt"
	"io"
	"math/rand"
	"os"
	"sync"
	"testing"

	"github.com/restic/restic/internal/errors"
	"github.com/restic/restic/internal/repository/crypto"
	"github.com/restic/restic/internal/repository/pack"
	"github.com/restic/restic/internal/restic"
	"github.com/restic/restic/internal/test"
)

func randomID(rd io.Reader) restic.ID {
	id := restic.ID{}
	_, err := io.ReadFull(rd, id[:])
	if err != nil {
		panic(err)
	}
	return id
}

const maxBlobSize = 1 << 20

func fillPacks(t testing.TB, rnd *rand.Rand, pm *packerManager, buf []byte) (bytes int) {
	for range 102 {
		l := rnd.Intn(maxBlobSize)
		id := randomID(rnd)
		buf = buf[:l]
		// Only change a few bytes so we know we're not benchmarking the RNG.
		rnd.Read(buf[:min(l, 4)])

		n, err := pm.SaveBlob(context.TODO(), restic.DataBlob, id, buf, 0)
		if err != nil {
			t.Fatal(err)
		}
		if n != l+37 && n != l+37+36 {
			t.Errorf("Add() returned invalid number of bytes: want %v, got %v", l, n)
		}
		bytes += n
	}
	err := pm.Flush(context.TODO())
	if err != nil {
		t.Fatal(err)
	}
	return bytes
}

const randomSeed = 23

var (
	once      sync.Once
	totalSize int64
)

func TestPackerManager(t *testing.T) {
	bytes := testPackerManager(t)
	once.Do(func() { totalSize = bytes })
}

func testPackerManager(t testing.TB) int64 {
	rnd := rand.New(rand.NewSource(randomSeed))

	savedBytes := 0
	pm := newPackerManager(crypto.NewRandomKey(), restic.DataBlob, DefaultPackSize, defaultPackerCount, func(ctx context.Context, tp restic.BlobType, p *packer) error {
		err := p.Finalize()
		if err != nil {
			return err
		}
		savedBytes += int(p.Size())
		return nil
	})

	blobBuf := make([]byte, maxBlobSize)

	bytes := fillPacks(t, rnd, pm, blobBuf)
	// bytes does not include the last pack headers
	test.Assert(t, savedBytes == (bytes+36) || savedBytes == (bytes+72), "unexpected number of saved bytes, got %v, expected %v", savedBytes, bytes)

	t.Logf("saved %d bytes", bytes)
	return int64(bytes)
}

func TestPackerManagerWithOversizeBlob(t *testing.T) {
	packFiles := 0
	sizeLimit := uint(512 * 1024)
	pm := newPackerManager(crypto.NewRandomKey(), restic.DataBlob, sizeLimit, defaultPackerCount, func(ctx context.Context, tp restic.BlobType, p *packer) error {
		packFiles++
		return nil
	})

	for _, i := range []uint{sizeLimit / 2, sizeLimit, sizeLimit / 3} {
		_, err := pm.SaveBlob(context.TODO(), restic.DataBlob, restic.ID{}, make([]byte, i), 0)
		test.OK(t, err)
	}
	test.OK(t, pm.Flush(context.TODO()))

	// oversized blob must be stored in a separate packfile
	test.Assert(t, packFiles == 2, "unexpected number of packfiles %v, expected 2", packFiles)
}

func takePendingPackers(t *testing.T, pm *packerManager, _ *[]*packer) []*packer {
	pending, _, err := pm.TakePending()
	test.OK(t, err)
	return pending
}

func flushPackers(t *testing.T, pm *packerManager, flushed *[]*packer) []*packer {
	test.OK(t, pm.Flush(context.TODO()))
	return *flushed
}

func TestPackerManagerMergeKeepsHeaderEntriesLimit(t *testing.T) {
	limit := int(pack.MaxHeaderEntries)
	half := limit / 2

	for _, tc := range []struct {
		name   string
		take   func(t *testing.T, pm *packerManager, flushed *[]*packer) []*packer
		counts []int
		want   []int
	}{
		{"merged", takePendingPackers, []int{3, 4}, []int{7}},
		{"merged up to the limit", takePendingPackers, []int{half, limit - half}, []int{limit}},
		{"kept apart beyond the limit", takePendingPackers, []int{half + 1, limit - half}, []int{half + 1, limit - half}},
		{"kept apart beyond the limit by Flush", flushPackers, []int{limit - half, half + 1}, []int{limit - half, half + 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var flushed []*packer
			pm := newPackerManager(crypto.NewRandomKey(), restic.TreeBlob, MaxPackSize, len(tc.counts), func(_ context.Context, _ restic.BlobType, p *packer) error {
				flushed = append(flushed, p)
				return nil
			})
			for i, count := range tc.counts {
				p, err := pm.newPacker()
				test.OK(t, err)
				for range count {
					// compressed entries are the largest, only they fill the header at MaxHeaderEntries
					_, err := p.Add(restic.TreeBlob, restic.ID{}, nil, 1)
					test.OK(t, err)
				}
				pm.packers[i] = p
			}

			var counts []int
			for _, p := range tc.take(t, pm, &flushed) {
				counts = append(counts, p.Count())
				test.OK(t, p.Finalize())
			}
			test.Equals(t, tc.want, counts)
		})
	}
}

func TestPackerManagerDropsCompletedUploads(t *testing.T) {
	pm := newPackerManager(crypto.NewRandomKey(), restic.TreeBlob, MinPackSize, defaultPackerCount, func(context.Context, restic.BlobType, *packer) error { return nil })
	pm.trackQueued = true
	pending := make(chan struct{})
	test.OK(t, pm.queue(t.Context(), restic.TreeBlob, &packer{stored: pending}))
	for range 1000 {
		done := make(chan struct{})
		test.OK(t, pm.queue(t.Context(), restic.TreeBlob, &packer{stored: done}))
		close(done)
	}
	test.Assert(t, len(pm.queued) <= 2, "tracking %d uploads with only one outstanding", len(pm.queued))
	_, stored, err := pm.TakePending()
	test.OK(t, err)
	test.Assert(t, len(stored) > 0 && stored[0] == pending, "dropped an upload still in flight")
}

func TestPackerManagerTakePendingReturnsQueuedPacks(t *testing.T) {
	for _, track := range []bool{true, false} {
		t.Run(fmt.Sprintf("trackQueued=%v", track), func(t *testing.T) {
			var queued []*packer
			pm := newPackerManager(crypto.NewRandomKey(), restic.TreeBlob, MinPackSize, defaultPackerCount, func(_ context.Context, _ restic.BlobType, p *packer) error {
				queued = append(queued, p)
				return nil
			})
			pm.trackQueued = track

			_, err := pm.SaveBlob(context.TODO(), restic.TreeBlob, restic.ID{1}, make([]byte, MinPackSize), 0)
			test.OK(t, err)
			_, err = pm.SaveBlob(context.TODO(), restic.TreeBlob, restic.ID{2}, []byte("pending"), 0)
			test.OK(t, err)
			test.Equals(t, 1, len(queued))

			pending, stored, err := pm.TakePending()
			test.OK(t, err)
			test.Equals(t, 1, len(pending))
			test.Equals(t, 1, pending[0].Count())
			if !track {
				test.Equals(t, 0, len(stored))
				return
			}
			test.Equals(t, 1, len(stored))
			test.Assert(t, stored[0] == (<-chan struct{})(queued[0].stored), "TakePending returned the channel of another packer")

			_, stored, err = pm.TakePending()
			test.OK(t, err)
			test.Equals(t, 0, len(stored))
		})
	}
}

func TestPackerManagerMergeClosesMergedTempFile(t *testing.T) {
	pm := newPackerManager(crypto.NewRandomKey(), restic.TreeBlob, MaxPackSize, 2, func(context.Context, restic.BlobType, *packer) error {
		return nil
	})
	var packers []*packer
	for i := range 2 {
		p, err := pm.newPacker()
		test.OK(t, err)
		_, err = p.Add(restic.TreeBlob, restic.ID{byte(i)}, []byte("tree"), 0)
		test.OK(t, err)
		pm.packers[i] = p
		packers = append(packers, p)
	}

	pending, _, err := pm.TakePending()
	test.OK(t, err)
	test.Equals(t, []*packer{packers[0]}, pending)
	test.Assert(t, errors.Is(packers[1].tmpfile.Close(), os.ErrClosed), "the temp file of the merged packer is still open")
	test.OK(t, packers[0].tmpfile.Close())
}

func BenchmarkPackerManager(t *testing.B) {
	// Run testPackerManager if it hasn't run already, to set totalSize.
	once.Do(func() {
		totalSize = testPackerManager(t)
	})

	rnd := rand.New(rand.NewSource(randomSeed))
	blobBuf := make([]byte, maxBlobSize)

	t.ReportAllocs()
	t.SetBytes(totalSize)
	t.ResetTimer()

	for i := 0; i < t.N; i++ {
		rnd.Seed(randomSeed)
		pm := newPackerManager(crypto.NewRandomKey(), restic.DataBlob, DefaultPackSize, defaultPackerCount, func(ctx context.Context, t restic.BlobType, p *packer) error {
			return nil
		})
		fillPacks(t, rnd, pm, blobBuf)
	}
}
