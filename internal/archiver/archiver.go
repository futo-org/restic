package archiver

import (
	"context"
	"fmt"
	"os"
	"path"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/restic/restic/internal/data"
	"github.com/restic/restic/internal/debug"
	"github.com/restic/restic/internal/errors"
	"github.com/restic/restic/internal/feature"
	"github.com/restic/restic/internal/fs"
	"github.com/restic/restic/internal/restic"
	"golang.org/x/sync/errgroup"
)

// SelectByNameFunc returns true for all items that should be included (files and
// dirs). If false is returned, files are ignored and dirs are not even walked.
type SelectByNameFunc func(item string) bool

// SelectFunc returns true for all items that should be included (files and
// dirs). If false is returned, files are ignored and dirs are not even walked.
type SelectFunc func(item string, fi *fs.ExtendedFileInfo, fs fs.FS) bool

// ErrorFunc is called when an error during archiving occurs. When nil is
// returned, the archiver continues, otherwise it aborts and passes the error
// up the call stack.
type ErrorFunc func(file string, err error) error

// ItemStats collects some statistics about a particular file or directory.
type ItemStats struct {
	DataBlobs      int    // number of new data blobs added for this item
	DataSize       uint64 // sum of the sizes of all new data blobs
	DataSizeInRepo uint64 // sum of the bytes added to the repo (including compression and crypto overhead)
	TreeBlobs      int    // number of new tree blobs added for this item
	TreeSize       uint64 // sum of the sizes of all new tree blobs
	TreeSizeInRepo uint64 // sum of the bytes added to the repo (including compression and crypto overhead)
}

type ChangeStats struct {
	New       uint
	Changed   uint
	Unchanged uint
}

type Summary struct {
	BackupStart    time.Time
	BackupEnd      time.Time
	Files, Dirs    ChangeStats
	ProcessedBytes uint64
	ItemStats

	// FilesResumed and BytesResumed count the files stored by an interrupted
	// backup that were reused instead of read again.
	FilesResumed uint
	BytesResumed uint64
}

// Add adds other to the current ItemStats.
func (s *ItemStats) Add(other ItemStats) {
	s.DataBlobs += other.DataBlobs
	s.DataSize += other.DataSize
	s.DataSizeInRepo += other.DataSizeInRepo
	s.TreeBlobs += other.TreeBlobs
	s.TreeSize += other.TreeSize
	s.TreeSizeInRepo += other.TreeSizeInRepo
}

// toNoder returns a data.Node for a File.
type toNoder interface {
	ToNode(ignoreXattrListError bool, warnf func(format string, args ...any)) (*data.Node, error)
}

type archiverRepo interface {
	restic.ListerLoaderUnpacked
	restic.Loader
	restic.WithBlobUploader
	restic.SaverUnpacked[restic.WriteableFileType]

	LookupBlob(bh restic.BlobHandle) []restic.PackBlob
	ChunkerFactory() restic.ChunkerFactory
}

// Archiver saves a directory structure to the repo.
//
// An Archiver has a number of worker goroutines handling saving the different
// data structures to the repository, the details are implemented by the
// fileSaver, blobSaver, and treeSaver types.
//
// The main goroutine (the one calling Snapshot()) traverses the directory tree
// and delegates all work to these worker pools. They return a futureNode which
// can be resolved later, by calling Wait() on it.
type Archiver struct {
	Repo         archiverRepo
	SelectByName SelectByNameFunc
	Select       SelectFunc
	FS           fs.FS
	Options      Options

	fileSaver *fileSaver
	treeSaver *treeSaver
	walkers   chan struct{}
	mu        sync.Mutex
	summary   *Summary

	// Error is called for all errors that occur during backup.
	Error ErrorFunc

	// CompleteItem is called for all files and dirs once they have been
	// processed successfully. The parameter item contains the path as it will
	// be in the snapshot after saving. s contains some statistics about this
	// particular file/dir.
	//
	// Once reading a file has completed successfully (but not saving it yet),
	// CompleteItem will be called with a zero ItemAction.
	//
	// CompleteItem may be called asynchronously from several different
	// goroutines!
	CompleteItem func(item string, action ItemAction, s ItemStats, d time.Duration)

	// StartFile is called when a file is being processed by a worker.
	StartFile func(filename string)

	// CompleteBlob is called for all saved blobs for files.
	CompleteBlob func(bytes uint64)

	// WithAtime configures if the access time for files and directories should
	// be saved. Enabling it may result in much metadata, so it's off by
	// default.
	WithAtime bool

	// Flags controlling change detection. See doc/040_backup.rst for details.
	ChangeIgnoreFlags uint

	// for excluded items
	ExcludedItem func(path string)

	// Resume offers the files stored by an interrupted run of this backup and
	// records the progress of this one. It is optional.
	Resume *ResumeJournal

	// ResumedFile is called for every file reused from Resume.
	ResumedFile func(size uint64)

	persistProgress func(ctx context.Context) error
}

// Flags for the ChangeIgnoreFlags bitfield.
const (
	ChangeIgnoreCtime = 1 << iota
	ChangeIgnoreInode
)

// Options is used to configure the archiver.
type Options struct {
	// ReadConcurrency sets how many files are read in concurrently. If
	// it's set to zero, at most two files are read in concurrently (which
	// turned out to be a good default for most situations).
	ReadConcurrency uint

	// SaveTreeConcurrency sets how many trees are marshalled and saved to the
	// repo concurrently.
	SaveTreeConcurrency uint

	// WalkConcurrency sets how many directory entries are inspected (opened,
	// stat'ed and their extended attributes read) concurrently. One keeps the
	// sequential walk; higher values hide filesystem latency, which dominates
	// incremental backups of network filesystems.
	WalkConcurrency uint

	// ResumeInterval sets how often the progress of the backup is persisted
	// for a later resume, when Archiver.Resume is set.
	ResumeInterval time.Duration
}

// applyDefaults returns a copy of o with the default options set for all unset
// fields.
func (o Options) applyDefaults() Options {
	if o.ReadConcurrency == 0 {
		// two is a sweet spot for almost all situations. We've done some
		// experiments documented here:
		// https://github.com/borgbackup/borg/issues/3500
		o.ReadConcurrency = 2
	}

	if o.SaveTreeConcurrency == 0 {
		// can either wait for a file, wait for a tree, serialize a tree or wait for saveblob
		// the last two are cpu-bound and thus mutually exclusive.
		// Also allow waiting for ReadConcurrency files, this is the maximum of files
		// which currently can be in progress. The main backup loop blocks when trying to queue
		// more files to read.
		o.SaveTreeConcurrency = uint(runtime.GOMAXPROCS(0)) + o.ReadConcurrency
	}

	if o.WalkConcurrency == 0 {
		o.WalkConcurrency = 1
	}

	if o.ResumeInterval == 0 {
		// restic saves a pending index once it is this old
		o.ResumeInterval = 10 * time.Minute
	}

	return o
}

// New initializes a new archiver.
func New(repo archiverRepo, filesystem fs.FS, opts Options) *Archiver {
	arch := &Archiver{
		Repo:         repo,
		SelectByName: func(_ string) bool { return true },
		Select:       func(_ string, _ *fs.ExtendedFileInfo, _ fs.FS) bool { return true },
		FS:           filesystem,
		Options:      opts.applyDefaults(),

		CompleteItem: func(string, ItemAction, ItemStats, time.Duration) {},
		StartFile:    func(string) {},
		CompleteBlob: func(uint64) {},
		ExcludedItem: func(string) {},
		ResumedFile:  func(uint64) {},
	}

	if arch.Options.WalkConcurrency > 1 {
		arch.walkers = make(chan struct{}, arch.Options.WalkConcurrency-1)
	}

	return arch
}

// tryStartWalker reserves one of the additional walker goroutines. It never
// blocks: when all are busy, the caller inspects the entry itself, which bounds
// the number of goroutines without the risk of a deadlock.
func (arch *Archiver) tryStartWalker() bool {
	if arch.walkers == nil {
		return false
	}
	select {
	case arch.walkers <- struct{}{}:
		return true
	default:
		return false
	}
}

func (arch *Archiver) stopWalker() {
	<-arch.walkers
}

type pendingEntry struct {
	pathname string
	fn       futureNode
	excluded bool
	err      error
	done     chan struct{}
}

func (e *pendingEntry) wait(ctx context.Context) error {
	if e.done == nil {
		return nil
	}
	select {
	case <-e.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// error calls arch.Error if it is set and the error is different from context.Canceled.
func (arch *Archiver) error(item string, err error) error {
	if arch.Error == nil || err == nil {
		return err
	}

	if errors.Is(err, context.Canceled) {
		return err
	}

	// not all errors include the filepath, thus add it if it is missing
	if !strings.Contains(err.Error(), item) {
		err = fmt.Errorf("%v: %w", item, err)
	}

	errf := arch.Error(item, err)
	if err != errf {
		debug.Log("item %v: error was filtered by handler, before: %q, after: %v", item, err, errf)
	}
	return errf
}

func (arch *Archiver) trackItem(item string, previous, current *data.Node, s ItemStats, d time.Duration) {
	action := itemProgressAction(previous, current)
	arch.CompleteItem(item, action, s, d)

	arch.mu.Lock()
	defer arch.mu.Unlock()

	arch.summary.ItemStats.Add(s)

	if action.IsZero() {
		// last item or an error occurred
		return
	}

	arch.summary.ProcessedBytes += current.Size

	switch action {
	case ActionDirNew:
		arch.summary.Dirs.New++
	case ActionDirUnchanged:
		arch.summary.Dirs.Unchanged++
	case ActionDirModified:
		arch.summary.Dirs.Changed++

	case ActionFileNew:
		arch.summary.Files.New++
	case ActionFileUnchanged:
		arch.summary.Files.Unchanged++
	case ActionFileModified:
		arch.summary.Files.Changed++
	}
}

// nodeFromFileInfo returns the restic node from an os.FileInfo.
func (arch *Archiver) nodeFromFileInfo(snPath, filename string, meta toNoder, ignoreXattrListError bool) (*data.Node, error) {
	node, err := meta.ToNode(ignoreXattrListError, func(format string, args ...any) {
		_ = arch.error(filename, fmt.Errorf(format, args...))
	})
	// node does not exist. This prevents all further processing for this file.
	// If an error and a node are returned, then preserve as much data as possible (see below).
	if err != nil && node == nil {
		return nil, err
	}
	if !arch.WithAtime {
		node.AccessTime = node.ModTime
	}
	if feature.Flag.Enabled(feature.DeviceIDForHardlinks) {
		if node.Links == 1 || node.Type == data.NodeTypeDir {
			// the DeviceID is only necessary for hardlinked files
			// when using subvolumes or snapshots their deviceIDs tend to change which causes
			// restic to upload new tree blobs
			node.DeviceID = 0
		}
	}
	// overwrite name to match that within the snapshot
	node.Name = path.Base(snPath)
	// do not filter error for nodes of irregular or invalid type
	if node.Type != data.NodeTypeIrregular && node.Type != data.NodeTypeInvalid && err != nil {
		err = fmt.Errorf("incomplete metadata for %v: %w", filename, err)
		return node, arch.error(filename, err)
	}
	return node, err
}

// loadSubtree tries to load the subtree referenced by node. In case of an error, nil is returned.
// If there is no node to load, then nil is returned without an error.
func (arch *Archiver) loadSubtree(ctx context.Context, node *data.Node) (data.TreeNodeIterator, error) {
	if node == nil || node.Type != data.NodeTypeDir || node.Subtree == nil {
		return nil, nil
	}

	tree, err := data.LoadTree(ctx, arch.Repo, *node.Subtree)
	if err != nil {
		debug.Log("unable to load tree %v: %v", node.Subtree.Str(), err)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		// a tree in the repository is not readable -> warn the user
		return nil, arch.wrapLoadTreeError(*node.Subtree, err)
	}

	return tree, nil
}

func (arch *Archiver) wrapLoadTreeError(id restic.ID, err error) error {
	if _, ok := arch.Repo.LookupBlobSize(restic.BlobHandle{Type: restic.TreeBlob, ID: id}); ok {
		err = errors.Errorf("tree %v could not be loaded; the repository could be damaged: %v", id, err)
	} else {
		err = errors.Errorf("tree %v is not known; the repository could be damaged, run `repair index` to try to repair it", id)
	}
	return err
}

// saveDir stores a directory in the repo and returns the node. snPath is the
// path within the current snapshot.
func (arch *Archiver) saveDir(ctx context.Context, snPath string, dir string, meta fs.File, previous data.TreeNodeIterator, resumed []data.TreeNodeIterator, complete fileCompleteFunc) (d futureNode, err error) {
	debug.Log("%v %v", snPath, dir)

	treeNode, names, err := arch.dirToNodeAndEntries(snPath, dir, meta)
	if err != nil {
		return futureNode{}, err
	}

	entries := make([]*pendingEntry, 0, len(names))
	// Never leave walkers behind: on an error they would keep inspecting
	// entries after the backup has returned.
	defer func() {
		for _, entry := range entries {
			if entry.done != nil {
				<-entry.done
			}
		}
	}()

	finder := newPreviousFinder(previous, resumed)
	defer finder.Close()

	for i, name := range names {
		// test if context has been cancelled
		if ctx.Err() != nil {
			debug.Log("context has been cancelled, aborting")
			return futureNode{}, ctx.Err()
		}

		if i > 0 && name == names[i-1] && len(entries) > 0 {
			// Skip duplicate directory entry if it was already excluded.
			// This avoids printing errors about duplicate directory entries even though the entry in question is ignored.
			last := entries[len(entries)-1]
			if err := last.wait(ctx); err != nil {
				return futureNode{}, err
			}
			if last.err == nil && last.excluded {
				continue
			}
		}

		pathname := arch.FS.Join(dir, name)
		oldNode, resumedNodes, err := finder.Find(name)
		err = arch.error(pathname, err)
		if err != nil {
			return futureNode{}, err
		}
		snItem := join(snPath, name)
		entry := &pendingEntry{pathname: pathname}
		entries = append(entries, entry)

		if arch.tryStartWalker() {
			entry.done = make(chan struct{})
			go func() {
				defer arch.stopWalker()
				defer close(entry.done)
				entry.fn, entry.excluded, entry.err = arch.save(ctx, snItem, pathname, oldNode, resumedNodes, false)
			}()
			continue
		}

		entry.fn, entry.excluded, entry.err = arch.save(ctx, snItem, pathname, oldNode, resumedNodes, false)
	}

	// Every entry has to finish before this tree is queued: the tree saver must
	// receive subtrees before the trees containing them, as in a sequential
	// walk, or its workers can end up waiting on each other.
	nodes := make([]futureNode, 0, len(entries))
	for _, entry := range entries {
		if err := entry.wait(ctx); err != nil {
			return futureNode{}, err
		}

		// return error early if possible
		if entry.err != nil {
			err := arch.error(entry.pathname, entry.err)
			if err == nil {
				// ignore error
				continue
			}

			return futureNode{}, err
		}

		if entry.excluded {
			continue
		}

		nodes = append(nodes, entry.fn)
	}

	fn := arch.treeSaver.Save(ctx, snPath, dir, treeNode, nodes, complete)

	return fn, nil
}

func (arch *Archiver) dirToNodeAndEntries(snPath, dir string, meta fs.File) (node *data.Node, names []string, err error) {
	err = meta.MakeReadable()
	if err != nil {
		return nil, nil, fmt.Errorf("openfile for readdirnames failed: %w", err)
	}

	node, err = arch.nodeFromFileInfo(snPath, dir, meta, false)
	if err != nil {
		return nil, nil, err
	}
	if node.Type != data.NodeTypeDir {
		return nil, nil, fmt.Errorf("directory %q changed type, refusing to archive", snPath)
	}

	names, err = meta.Readdirnames(-1)
	if err != nil {
		return nil, nil, fmt.Errorf("readdirnames %v failed: %w", dir, err)
	}
	sort.Strings(names)

	return node, names, nil
}

// futureNode holds a reference to a channel that returns a FutureNodeResult
// or a reference to an already existing result. If the result is available
// immediately, then storing a reference directly requires less memory than
// using the indirection via a channel.
type futureNode struct {
	ch  <-chan futureNodeResult
	res *futureNodeResult
}

type futureNodeResult struct {
	snPath, target string

	node  *data.Node
	stats ItemStats
	err   error
}

func newFutureNode() (futureNode, chan<- futureNodeResult) {
	ch := make(chan futureNodeResult, 1)
	return futureNode{ch: ch}, ch
}

func newFutureNodeWithResult(res futureNodeResult) futureNode {
	return futureNode{
		res: &res,
	}
}

func (fn *futureNode) take(ctx context.Context) futureNodeResult {
	if fn.res != nil {
		res := fn.res
		// free result
		fn.res = nil
		return *res
	}
	select {
	case res, ok := <-fn.ch:
		if ok {
			// free channel
			fn.ch = nil
			return res
		}
	case <-ctx.Done():
		return futureNodeResult{err: ctx.Err()}
	}
	if ctx.Err() != nil {
		return futureNodeResult{err: ctx.Err()}
	}
	return futureNodeResult{err: errors.Errorf("no result")}
}

// allBlobsPresent checks if all blobs (contents) of the given node are
// present in the index.
func (arch *Archiver) allBlobsPresent(previous *data.Node) bool {
	// check if all blobs are contained in index
	for _, id := range previous.Content {
		if _, ok := arch.Repo.LookupBlobSize(restic.BlobHandle{Type: restic.DataBlob, ID: id}); !ok {
			return false
		}
	}
	return true
}

// save saves a target (file or directory) to the repo. If the item is
// excluded, this function returns a nil node and error, with excluded set to
// true.
//
// Errors and completion needs to be handled by the caller.
//
// snPath is the path within the current snapshot.
//
// explicit is true when this path was a backup target (tree leaf with Explicit
// set); Excludes (`SelectByName` and `Select`) are skipped for that path only.
//
// previous is the node in the parent snapshot, resumed holds the nodes stored
// for this path by an interrupted backup.
func (arch *Archiver) save(ctx context.Context, snPath, target string, previous *data.Node, resumed []*data.Node, explicit bool) (fn futureNode, excluded bool, err error) {
	start := time.Now()

	debug.Log("%v target %q, previous %v", snPath, target, previous)
	abstarget, err := arch.FS.Abs(target)
	if err != nil {
		return futureNode{}, false, err
	}

	filterError := func(err error) (futureNode, bool, error) {
		err = arch.error(abstarget, err)
		if err != nil {
			return futureNode{}, false, errors.WithStack(err)
		}
		return futureNode{}, true, nil
	}
	filterNotExist := func(err error) error {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	// exclude files by path before running Lstat to reduce number of lstat calls
	if !explicit && !arch.SelectByName(abstarget) {
		debug.Log("%v is excluded by path", target)
		arch.ExcludedItem(abstarget)
		return futureNode{}, true, nil
	}

	meta, err := arch.FS.OpenFile(target, fs.O_NOFOLLOW, true)
	if err != nil {
		debug.Log("open metadata for %v returned error: %v", target, err)
		// ignore if file disappeared since it was returned by readdir
		return filterError(filterNotExist(err))
	}
	closeFile := true
	defer func() {
		if closeFile {
			cerr := meta.Close()
			if err == nil {
				err = cerr
			}
		}
	}()

	// get file info and run remaining select functions that require file information
	fi, err := meta.Stat()
	if err != nil {
		debug.Log("lstat() for %v returned error: %v", target, err)
		// ignore if file disappeared since it was returned by readdir
		return filterError(filterNotExist(err))
	}
	if !explicit && !arch.Select(abstarget, fi, arch.FS) {
		debug.Log("%v is excluded", target)
		arch.ExcludedItem(abstarget)
		return futureNode{}, true, nil
	}

	switch {
	case fi.Mode.IsRegular():
		debug.Log("  %v regular file", target)

		// check if the file has not changed before performing a fopen operation (more expensive, specially
		// in network filesystems)
		if previous != nil && !fileChanged(fi, previous, arch.ChangeIgnoreFlags) {
			if arch.allBlobsPresent(previous) {
				debug.Log("%v hasn't changed, using old list of blobs", target)
				arch.trackItem(snPath, previous, previous, ItemStats{}, time.Since(start))
				arch.CompleteBlob(previous.Size)
				node, err := arch.nodeFromFileInfo(snPath, target, meta, false)
				if err != nil {
					return futureNode{}, false, err
				}

				// copy list of blobs
				node.Content = previous.Content

				fn = newFutureNodeWithResult(futureNodeResult{
					snPath: snPath,
					target: target,
					node:   node,
				})
				return fn, false, nil
			}

			debug.Log("%v hasn't changed, but contents are missing!", target)
			// There are contents missing - inform user!
			err := errors.Errorf("parts of %v not found in the repository index; storing the file again", target)
			err = arch.error(abstarget, err)
			if err != nil {
				return futureNode{}, false, err
			}
		}

		if fn, ok, err := arch.reuseResumedFile(snPath, target, meta, fi, previous, resumed, start); ok || err != nil {
			return fn, false, err
		}

		// reopen file and do an fstat() on the open file to check it is still
		// a file (and has not been exchanged for e.g. a symlink)
		err := meta.MakeReadable()
		if err != nil {
			debug.Log("MakeReadable() for %v returned error: %v", target, err)
			return filterError(err)
		}

		fi, err := meta.Stat()
		if err != nil {
			debug.Log("stat() on opened file %v returned error: %v", target, err)
			return filterError(err)
		}

		// make sure it's still a file
		if !fi.Mode.IsRegular() {
			err = errors.Errorf("file %q changed type, refusing to archive", target)
			return filterError(err)
		}

		closeFile = false

		// Save will close the file, we don't need to do that
		fn = arch.fileSaver.Save(ctx, snPath, target, meta, func() {
			arch.StartFile(snPath)
		}, func() {
			arch.trackItem(snPath, nil, nil, ItemStats{}, 0)
		}, func(node *data.Node, stats ItemStats) {
			arch.trackItem(snPath, previous, node, stats, time.Since(start))
			arch.fileDone(snPath, node)
		})

	case fi.Mode.IsDir():
		debug.Log("  %v dir", target)

		snItem := snPath + "/"
		oldSubtree, err := arch.loadSubtree(ctx, previous)
		if err != nil {
			err = arch.error(abstarget, err)
		}
		if err != nil {
			return futureNode{}, false, err
		}

		fn, err = arch.saveDir(ctx, snPath, target, meta, oldSubtree, arch.resumedTrees(ctx, snPath, subtreeID(previous)),
			func(node *data.Node, stats ItemStats) {
				arch.trackItem(snItem, previous, node, stats, time.Since(start))
				arch.dirDone(snPath, node)
			})
		if err != nil {
			debug.Log("SaveDir for %v returned error: %v", snPath, err)
			return futureNode{}, false, err
		}

	case fi.Mode&os.ModeSocket > 0:
		debug.Log("  %v is a socket, ignoring", target)
		return futureNode{}, true, nil

	default:
		debug.Log("  %v other", target)

		node, err := arch.nodeFromFileInfo(snPath, target, meta, false)
		if err != nil {
			return futureNode{}, false, err
		}
		fn = newFutureNodeWithResult(futureNodeResult{
			snPath: snPath,
			target: target,
			node:   node,
		})
	}

	debug.Log("return after %.3f", time.Since(start).Seconds())

	return fn, false, nil
}

// fileChanged tries to detect whether a file's content has changed compared
// to the contents of node, which describes the same path in the parent backup.
// It should only be run for regular files.
func fileChanged(fi *fs.ExtendedFileInfo, node *data.Node, ignoreFlags uint) bool {
	switch {
	case node == nil:
		return true
	case node.Type != data.NodeTypeFile:
		// We're only called for regular files, so this is a type change.
		return true
	case uint64(fi.Size) != node.Size:
		return true
	case !fi.ModTime.Equal(node.ModTime):
		return true
	}

	checkCtime := ignoreFlags&ChangeIgnoreCtime == 0
	checkInode := ignoreFlags&ChangeIgnoreInode == 0

	switch {
	case checkCtime && !fi.ChangeTime.Equal(node.ChangeTime):
		return true
	case checkInode && node.Inode != fi.Inode:
		return true
	}

	return false
}

// join returns all elements separated with a forward slash.
func join(elem ...string) string {
	return path.Join(elem...)
}

// saveTree stores a Tree in the repo, returned is the tree. snPath is the path
// within the current snapshot.
func (arch *Archiver) saveTree(ctx context.Context, snPath string, atree *tree, previous data.TreeNodeIterator, resumed []data.TreeNodeIterator, complete fileCompleteFunc) (futureNode, int, error) {

	var node *data.Node
	if snPath != "/" {
		if atree.FileInfoPath == "" {
			return futureNode{}, 0, errors.Errorf("FileInfoPath for %v is empty", snPath)
		}

		var err error
		node, err = arch.dirPathToNode(snPath, atree.FileInfoPath)
		if err != nil {
			return futureNode{}, 0, err
		}
	} else {
		// fake root node
		node = &data.Node{}
	}

	debug.Log("%v (%v nodes)", snPath, len(atree.Nodes))
	nodeNames := atree.NodeNames()
	nodes := make([]futureNode, 0, len(nodeNames))

	finder := newPreviousFinder(previous, resumed)
	defer finder.Close()

	// iterate over the nodes of atree in lexicographic (=deterministic) order
	for _, name := range nodeNames {
		subatree := atree.Nodes[name]

		// test if context has been cancelled
		if ctx.Err() != nil {
			return futureNode{}, 0, ctx.Err()
		}

		// this is a leaf node
		if subatree.Leaf() {
			pathname := join(snPath, name)
			oldNode, resumedNodes, err := finder.Find(name)
			err = arch.error(pathname, err)
			if err != nil {
				return futureNode{}, 0, err
			}
			fn, excluded, err := arch.save(ctx, pathname, subatree.Path, oldNode, resumedNodes, subatree.Explicit)

			if err != nil {
				err = arch.error(subatree.Path, err)
				if err == nil {
					// ignore error
					continue
				}
				return futureNode{}, 0, err
			}

			if !excluded {
				nodes = append(nodes, fn)
			}
			continue
		}

		snItem := join(snPath, name) + "/"
		start := time.Now()

		oldNode, _, err := finder.Find(name)
		err = arch.error(snItem, err)
		if err != nil {
			return futureNode{}, 0, err
		}
		oldSubtree, err := arch.loadSubtree(ctx, oldNode)
		if err != nil {
			err = arch.error(join(snPath, name), err)
		}
		if err != nil {
			return futureNode{}, 0, err
		}

		// not a leaf node, archive subtree
		subPath := join(snPath, name)
		fn, _, err := arch.saveTree(ctx, subPath, &subatree, oldSubtree, arch.resumedTrees(ctx, subPath, subtreeID(oldNode)), func(n *data.Node, is ItemStats) {
			arch.trackItem(snItem, oldNode, n, is, time.Since(start))
			arch.dirDone(subPath, n)
		})
		if err != nil {
			err = arch.error(join(snPath, name), err)
			if err == nil {
				// ignore error
				continue
			}
			return futureNode{}, 0, err
		}

		nodes = append(nodes, fn)
	}

	fn := arch.treeSaver.Save(ctx, snPath, atree.FileInfoPath, node, nodes, complete)
	return fn, len(nodes), nil
}

func (arch *Archiver) dirPathToNode(snPath, target string) (node *data.Node, err error) {
	meta, err := arch.FS.OpenFile(target, 0, true)
	if err != nil {
		return nil, err
	}
	defer func() {
		cerr := meta.Close()
		if err == nil {
			err = cerr
		}
	}()

	debug.Log("%v, reading dir node data from %v", snPath, target)
	// in some cases reading xattrs for directories above the backup source is not allowed
	// thus ignore errors for such folders.
	node, err = arch.nodeFromFileInfo(snPath, target, meta, true)
	if err != nil {
		return nil, err
	}
	if node.Type != data.NodeTypeDir {
		return nil, errors.Errorf("path is not a directory: %v", target)
	}
	return node, err
}

// resolveRelativeTargets replaces targets that only contain relative
// directories ("." or "../../") with the contents of the directory. Each
// element of target is processed with fs.Clean().
//
// Paths returned with Explicit true are those the user listed literally; paths
// inserted from directory expansion have Explicit false.
func resolveRelativeTargets(filesys fs.FS, targets []string) ([]backupTarget, error) {
	debug.Log("targets before resolving: %v", targets)
	result := make([]backupTarget, 0, len(targets))
	for _, target := range targets {
		if target != "" && filesys.VolumeName(target) == target {
			// special case to allow users to also specify a volume name "C:" instead of a path "C:\"
			target = target + filesys.Separator()
		} else {
			target = filesys.Clean(target)
		}
		pc, _ := pathComponents(filesys, target, false)
		if len(pc) > 0 {
			result = append(result, backupTarget{Path: target, Explicit: true})
			continue
		}

		debug.Log("replacing %q with readdir(%q)", target, target)
		entries, err := fs.Readdirnames(filesys, target, fs.O_NOFOLLOW)
		if err != nil {
			return nil, err
		}
		sort.Strings(entries)

		for _, name := range entries {
			result = append(result, backupTarget{
				Path:     filesys.Join(target, name),
				Explicit: false,
			})
		}
	}

	debug.Log("targets after resolving: %v", result)
	return result, nil
}

// SnapshotOptions collect attributes for a new snapshot.
type SnapshotOptions struct {
	Tags           data.TagList
	Hostname       string
	Excludes       []string
	BackupStart    time.Time
	Time           time.Time
	ParentSnapshot *data.Snapshot
	ProgramVersion string
	// SkipIfUnchanged omits the snapshot creation if it is identical to the parent snapshot.
	SkipIfUnchanged bool
	// Stop, once closed, ends the backup early without a snapshot. The data
	// saved so far is kept in the repository and the resume journal, and
	// Snapshot returns restic.ErrStopped. A failure that ends the archiver
	// while it stops is returned instead, but the errors of items the stop
	// abandoned are not reported. A stop after the root tree was saved is
	// ignored and the snapshot is created, unless the repository abandons its
	// uploads before all of them are stored.
	Stop <-chan struct{}
}

// loadParentTree loads a tree referenced by snapshot id. If id is null, nil is returned.
func (arch *Archiver) loadParentTree(ctx context.Context, sn *data.Snapshot) data.TreeNodeIterator {
	if sn == nil {
		return nil
	}

	if sn.Tree == nil {
		debug.Log("snapshot %v has empty tree %v", *sn.ID())
		return nil
	}

	debug.Log("load parent tree %v", *sn.Tree)
	tree, err := data.LoadTree(ctx, arch.Repo, *sn.Tree)
	if err != nil {
		debug.Log("unable to load tree %v: %v", *sn.Tree, err)
		if ctx.Err() == nil {
			_ = arch.error("/", arch.wrapLoadTreeError(*sn.Tree, err))
		}
		return nil
	}
	return tree
}

// runWorkers starts the worker pools, which are stopped when the context is cancelled.
func (arch *Archiver) runWorkers(ctx context.Context, wg workerGroup, uploader restic.BlobSaverAsync) {
	arch.fileSaver = newFileSaver(ctx, wg,
		uploader,
		arch.Repo.ChunkerFactory(),
		arch.Options.ReadConcurrency)
	arch.fileSaver.CompleteBlob = arch.CompleteBlob
	arch.fileSaver.NodeFromFileInfo = arch.nodeFromFileInfo

	arch.treeSaver = newTreeSaver(ctx, wg, arch.Options.SaveTreeConcurrency, uploader, arch.Error)
}

func (arch *Archiver) stopWorkers() {
	arch.fileSaver.TriggerShutdown()
	arch.treeSaver.TriggerShutdown()
	arch.fileSaver = nil
	arch.treeSaver = nil
}

// snapshotCheckTimeout is short because a cancelled backup still has to remove
// its lock.
const snapshotCheckTimeout = 1 * time.Second

// snapshotStored reports whether the backend stored a snapshot although ctx
// was cancelled before the backend confirmed it.
func (arch *Archiver) snapshotStored(ctx context.Context, id restic.ID) bool {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), snapshotCheckTimeout)
	defer cancel()

	_, err := arch.Repo.LoadUnpacked(ctx, restic.SnapshotFile, id)
	debug.Log("cancelled while saving snapshot %v, load error: %v", id, err)
	return err == nil
}

// Snapshot saves several targets and returns a snapshot.
func (arch *Archiver) Snapshot(ctx context.Context, targets []string, opts SnapshotOptions) (*data.Snapshot, restic.ID, *Summary, error) {
	arch.summary = &Summary{
		BackupStart: opts.BackupStart,
	}

	cleanTargets, err := resolveRelativeTargets(arch.FS, targets)
	if err != nil {
		return nil, restic.ID{}, nil, err
	}

	atree, err := newTree(arch.FS, cleanTargets)
	if err != nil {
		return nil, restic.ID{}, nil, err
	}

	var rootTreeID restic.ID

	var parentTree *restic.ID
	if opts.ParentSnapshot != nil {
		parentTree = opts.ParentSnapshot.Tree
	}

	err = arch.Repo.WithBlobUploader(ctx, func(ctx context.Context, uploader restic.BlobSaverWithAsync) error {
		archCtx, cancelArch := context.WithCancelCause(ctx)
		defer cancelArch(nil)
		watchStop(archCtx, opts.Stop, cancelArch)

		group, wgCtx := errgroup.WithContext(archCtx)
		wg := &archiverGroup{Group: group}
		saver := newStopSafeUploader(ctx, wgCtx, uploader)
		start := time.Now()
		stopResumeTick := arch.startResumeTick(wgCtx, ctx, wg, uploader)

		wg.Go(func() error {
			defer stopResumeTick()
			arch.runWorkers(wgCtx, wg, saver)

			debug.Log("starting snapshot")
			fn, nodeCount, err := arch.saveTree(wgCtx, "/", atree, arch.loadParentTree(wgCtx, opts.ParentSnapshot), arch.resumedTrees(wgCtx, "/", parentTree), func(n *data.Node, is ItemStats) {
				arch.trackItem("/", nil, nil, is, time.Since(start))
				arch.dirDone("/", n)
			})
			if err != nil {
				return err
			}

			fnr := fn.take(wgCtx)
			if fnr.err != nil {
				return fnr.err
			}

			if wgCtx.Err() != nil {
				return wgCtx.Err()
			}

			if nodeCount == 0 {
				return errors.New("snapshot is empty")
			}

			rootTreeID = *fnr.node.Subtree
			arch.stopWorkers()
			return nil
		})

		err = wg.Wait()
		debug.Log("err is %v", err)

		if err != nil && stopRequested(archCtx) && ctx.Err() == nil {
			if failure := wg.firstFailure(); failure != nil {
				debug.Log("failed while stopping: %v", failure)
				return failure
			}
			debug.Log("stopped, keeping the progress")
			return arch.keepProgress(saver)
		}
		if err != nil {
			debug.Log("error while saving tree: %v", err)
			return err
		}
		return nil
	})
	if err != nil {
		if arch.Resume != nil && isClosed(opts.Stop) {
			// keepProgress does not run if the stop came after the root tree was saved
			arch.Resume.keepFiles()
		}
		return nil, restic.ID{}, nil, err
	}

	if opts.ParentSnapshot != nil && opts.SkipIfUnchanged {
		ps := opts.ParentSnapshot
		if ps.Tree != nil && rootTreeID.Equal(*ps.Tree) {
			arch.summary.BackupEnd = time.Now()
			return nil, restic.ID{}, arch.summary, nil
		}
	}

	sn, err := data.NewSnapshot(targets, opts.Tags, opts.Hostname, opts.Time)
	if err != nil {
		return nil, restic.ID{}, nil, err
	}

	sn.ProgramVersion = opts.ProgramVersion
	sn.Excludes = opts.Excludes
	if opts.ParentSnapshot != nil {
		sn.Parent = opts.ParentSnapshot.ID()
	}
	sn.Tree = &rootTreeID
	arch.summary.BackupEnd = time.Now()
	sn.Summary = &data.SnapshotSummary{
		BackupStart: arch.summary.BackupStart,
		BackupEnd:   arch.summary.BackupEnd,

		FilesNew:            arch.summary.Files.New,
		FilesChanged:        arch.summary.Files.Changed,
		FilesUnmodified:     arch.summary.Files.Unchanged,
		DirsNew:             arch.summary.Dirs.New,
		DirsChanged:         arch.summary.Dirs.Changed,
		DirsUnmodified:      arch.summary.Dirs.Unchanged,
		DataBlobs:           arch.summary.ItemStats.DataBlobs,
		TreeBlobs:           arch.summary.ItemStats.TreeBlobs,
		DataAdded:           arch.summary.ItemStats.DataSize + arch.summary.ItemStats.TreeSize,
		DataAddedPacked:     arch.summary.ItemStats.DataSizeInRepo + arch.summary.ItemStats.TreeSizeInRepo,
		TotalFilesProcessed: arch.summary.Files.New + arch.summary.Files.Changed + arch.summary.Files.Unchanged,
		TotalBytesProcessed: arch.summary.ProcessedBytes,
	}

	id, err := data.SaveSnapshot(ctx, arch.Repo, sn)
	if err != nil && (ctx.Err() == nil || !arch.snapshotStored(ctx, id)) {
		return nil, restic.ID{}, nil, err
	}

	return sn, id, arch.summary, nil
}
