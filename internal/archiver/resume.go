package archiver

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/restic/restic/internal/data"
	"github.com/restic/restic/internal/debug"
	"github.com/restic/restic/internal/errors"
	"github.com/restic/restic/internal/fs"
	"github.com/restic/restic/internal/restic"
)

type treePackFlusher interface {
	FlushTreePacks(ctx context.Context) error
}

// previousFinder looks up the entries of a directory in the parent snapshot
// and in the trees a resume journal offers for it. A broken resumed tree is
// only dropped: unlike the parent, nothing promised that it is complete.
type previousFinder struct {
	parent  *data.TreeFinder
	resumed []*data.TreeFinder
	last    string
}

func newPreviousFinder(parent data.TreeNodeIterator, resumed []data.TreeNodeIterator) *previousFinder {
	f := &previousFinder{parent: data.NewTreeFinder(parent)}
	for _, tree := range resumed {
		f.resumed = append(f.resumed, data.NewTreeFinder(tree))
	}
	return f
}

// Find looks name up in the parent and in the resumed trees. A duplicate
// directory entry only gets the error of the parent: the resumed trees offer
// nothing for it but stay usable for the entries that follow.
func (f *previousFinder) Find(name string) (*data.Node, []*data.Node, error) {
	node, err := f.parent.Find(name)
	if name <= f.last {
		return node, nil, err
	}
	f.last = name

	var resumed []*data.Node
	for i, finder := range f.resumed {
		if finder == nil {
			continue
		}
		candidate, findErr := finder.Find(name)
		if findErr != nil {
			debug.Log("dropping resumed tree: %v", findErr)
			finder.Close()
			f.resumed[i] = nil
			continue
		}
		if candidate != nil {
			resumed = append(resumed, candidate)
		}
	}
	return node, resumed, err
}

func (f *previousFinder) Close() {
	f.parent.Close()
	for _, finder := range f.resumed {
		if finder != nil {
			finder.Close()
		}
	}
}

func subtreeID(node *data.Node) *restic.ID {
	if node == nil || node.Type != data.NodeTypeDir {
		return nil
	}
	return node.Subtree
}

// resumedTrees returns the trees the resume journal offers for the directory
// at snPath: the tree an interrupted backup stored for it, and the files it
// recorded while the directory was still open.
func (arch *Archiver) resumedTrees(ctx context.Context, snPath string, parentTree *restic.ID) []data.TreeNodeIterator {
	if arch.Resume == nil {
		return nil
	}

	var trees []data.TreeNodeIterator
	if id, ok := arch.Resume.tree(snPath); ok && (parentTree == nil || !id.Equal(*parentTree)) {
		tree, err := data.LoadTree(ctx, arch.Repo, id)
		if err != nil {
			debug.Log("unable to load resumed tree %v of %v: %v", id.Str(), snPath, err)
		} else {
			trees = append(trees, tree)
		}
	}

	if nodes := arch.Resume.takeFiles(snPath); len(nodes) > 0 {
		trees = append(trees, func(yield func(data.NodeOrError) bool) {
			for _, node := range nodes {
				if !yield(data.NodeOrError{Node: node}) {
					return
				}
			}
		})
	}
	return trees
}

// reuseResumedFile reuses the blobs of the first resumed node that describes
// the unchanged file and whose blobs are all in the index. Statistics compare
// the file with the parent snapshot, so that they match an uninterrupted run.
func (arch *Archiver) reuseResumedFile(snPath, target string, meta toNoder, fi *fs.ExtendedFileInfo, previous *data.Node, resumed []*data.Node, start time.Time) (futureNode, bool, error) {
	for _, candidate := range resumed {
		if fileChanged(fi, candidate, arch.ChangeIgnoreFlags) || !arch.allBlobsPresent(candidate) {
			continue
		}

		node, err := arch.nodeFromFileInfo(snPath, target, meta, false)
		if err != nil {
			return futureNode{}, false, err
		}
		node.Content = candidate.Content

		debug.Log("%v was stored by an interrupted backup, using its list of blobs", target)
		arch.trackItem(snPath, previous, node, ItemStats{}, time.Since(start))
		arch.CompleteBlob(node.Size)
		arch.trackResumed(node.Size)

		return newFutureNodeWithResult(futureNodeResult{
			snPath: snPath,
			target: target,
			node:   node,
		}), true, nil
	}
	return futureNode{}, false, nil
}

func (arch *Archiver) trackResumed(size uint64) {
	arch.mu.Lock()
	arch.summary.FilesResumed++
	arch.summary.BytesResumed += size
	arch.mu.Unlock()

	arch.ResumedFile(size)
}

func (arch *Archiver) fileDone(snPath string, node *data.Node) {
	if arch.Resume != nil {
		arch.Resume.fileDone(snPath, node)
	}
}

func (arch *Archiver) dirDone(snPath string, node *data.Node) {
	if arch.Resume != nil && node != nil && node.Subtree != nil {
		arch.Resume.dirDone(snPath, *node.Subtree)
	}
}

// treeStored reports whether a tree is in a pack. A tree can be known before
// that, while another directory with the same content is saving it.
func (arch *Archiver) treeStored(id restic.ID) bool {
	return len(arch.Repo.LookupBlob(restic.BlobHandle{Type: restic.TreeBlob, ID: id})) > 0
}

// startResumeTick persists the progress of the backup every ResumeInterval
// until the returned function is called or ctx is cancelled. A running tick
// uploads with uploadCtx and finishes, because cancelling its upload would
// fail the backup.
func (arch *Archiver) startResumeTick(ctx, uploadCtx context.Context, wg workerGroup, uploader restic.BlobSaverWithAsync) func() {
	if arch.Resume == nil {
		return func() {}
	}

	flusher, _ := uploader.(treePackFlusher)
	arch.persistProgress = func(ctx context.Context) error {
		// Files are recorded on both sides of the flush: a directory that
		// closes during it only keeps its files if some are recorded already,
		// and files finished during it would otherwise wait for the next tick.
		arch.Resume.flushFiles()
		if flusher != nil {
			if err := flusher.FlushTreePacks(ctx); err != nil {
				return fmt.Errorf("saving the progress of the backup: %w", err)
			}
			arch.Resume.dropHeld(arch.treeStored)
		}
		arch.Resume.flushFiles()
		return nil
	}

	stop := make(chan struct{})
	wg.Go(func() error {
		ticker := time.NewTicker(arch.Options.ResumeInterval)
		defer ticker.Stop()

		for {
			select {
			case <-stop:
				return nil
			case <-ctx.Done():
				return nil
			case <-ticker.C:
			}

			err := arch.persistProgress(uploadCtx)
			if errors.Is(err, restic.ErrStopped) {
				// The repository abandoned its uploads. This error could reach the
				// archiver before the stop does and cancel the blobs being saved.
				debug.Log("no longer saving the progress: %v", err)
				return nil
			}
			if err != nil {
				return err
			}
		}
	})

	var once sync.Once
	return func() {
		once.Do(func() { close(stop) })
	}
}
