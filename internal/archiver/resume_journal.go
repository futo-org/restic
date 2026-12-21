package archiver

import (
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/restic/restic/internal/data"
	"github.com/restic/restic/internal/debug"
	"github.com/restic/restic/internal/restic"
)

const (
	resumeJournalVersion = 1

	resumeRecordDir   = 1
	resumeRecordFiles = 2

	resumeRecordMaxNodes     = 1000
	resumeRecordMaxPlaintext = 1 << 20
	resumeFileMaxContentSize = 16 << 20
	resumeRecordMaxSize      = 64 << 20
	resumeHeldMaxSize        = 32 << 20

	resumeLockSuffix = ".lock"
	resumeTempSuffix = ".tmp"
)

// ResumeGroup holds what restic groups snapshots by when it looks for a
// parent, so that a journal is found under the same conditions as a parent.
type ResumeGroup struct {
	Host  *string  `json:"host,omitempty"`
	Paths []string `json:"paths,omitempty"`
	Tags  []string `json:"tags,omitempty"`
}

// Key returns the file name of the journal for this group.
func (g ResumeGroup) Key() string {
	if g.Paths != nil {
		paths := make([]string, 0, len(g.Paths))
		for _, p := range g.Paths {
			if abs, err := filepath.Abs(p); err == nil {
				p = abs
			}
			paths = append(paths, filepath.Clean(p))
		}
		sort.Strings(paths)
		g.Paths = slices.Compact(paths)
	}
	if g.Tags != nil {
		g.Tags = slices.Clone(g.Tags)
		sort.Strings(g.Tags)
		g.Tags = slices.Compact(g.Tags)
	}

	buf, err := json.Marshal(g)
	if err != nil {
		panic(err)
	}
	sum := sha256.Sum256(append([]byte("restic resume journal\x00"), buf...))
	return hex.EncodeToString(sum[:])
}

// ResumeJournal records the progress of a backup in the local cache so that a
// later run of an interrupted backup can reuse the files it already stored.
// Nothing in it is trusted: every reused file is checked against the file on
// disk and the repository index, as with a parent snapshot.
type ResumeJournal struct {
	path string
	aead cipher.AEAD
	lock *os.File

	mu      sync.Mutex
	file    *os.File
	broken  bool
	pending map[string][]*data.Node
	written map[string]struct{}

	held     []heldFiles
	heldSize int

	trees map[string]restic.ID
	files map[string][][]byte
}

// Recording reports whether the journal still records the progress of the
// backup. It stops recording after a write fails.
func (j *ResumeJournal) Recording() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return !j.broken
}

// ResumeStats describes what a journal offers to the current backup.
type ResumeStats struct {
	Dirs, Files int
}

// OpenResumeJournal opens and compacts the journal for key in dir. It returns
// nil when the journal is locked by another process or cannot be used. The
// repository index must be loaded, it decides which records are kept.
func OpenResumeJournal(dir, key string, aead cipher.AEAD, index blobIndex) *ResumeJournal {
	j, err := openResumeJournal(dir, key, aead, index)
	if err != nil {
		debug.Log("resume journal %v not used: %v", key, err)
		return nil
	}
	return j
}

var errResumeJournalLocked = errors.New("resume journal is locked by another process")

type blobIndex interface {
	LookupBlobSize(bh restic.BlobHandle) (uint, bool)
}

func openResumeJournal(dir, key string, aead cipher.AEAD, index blobIndex) (*ResumeJournal, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}

	name := filepath.Join(dir, key)
	lock, err := lockResumeJournal(name + resumeLockSuffix)
	if err != nil {
		return nil, err
	}

	j := &ResumeJournal{
		path:    name,
		aead:    aead,
		lock:    lock,
		pending: make(map[string][]*data.Node),
		written: make(map[string]struct{}),
		trees:   make(map[string]restic.ID),
		files:   make(map[string][][]byte),
	}

	if err := j.load(index); err != nil {
		_ = j.Close()
		return nil, err
	}
	return j, nil
}

func (j *ResumeJournal) load(index blobIndex) error {
	f, err := os.OpenFile(j.path, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return err
	}

	scan, err := readResumeRecords(f, j.aead)
	if err != nil {
		_ = f.Close()
		return err
	}
	kept, changed := compactResumeRecords(scan.records, index)
	j.use(kept, index)

	switch {
	case scan.clean && changed:
		f, err = j.rewrite(f, kept)
	case scan.clean:
		err = f.Truncate(scan.lastGood)
	default:
		err = f.Truncate(scan.framedEnd)
	}
	if err != nil {
		if f != nil {
			_ = f.Close()
		}
		return err
	}

	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		_ = f.Close()
		return err
	}
	now := time.Now()
	if err := os.Chtimes(j.path, now, now); err != nil {
		debug.Log("unable to refresh the mtime of %v: %v", j.path, err)
	}

	j.file = f
	return nil
}

// rewrite replaces the journal read from f with the given records of it and
// returns the new journal. f is closed in any case.
func (j *ResumeJournal) rewrite(f *os.File, records []resumeRecord) (*os.File, error) {
	tmp := j.path + resumeTempSuffix
	out, err := os.OpenFile(tmp, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	fail := func(err error) (*os.File, error) {
		_ = f.Close()
		_ = out.Close()
		_ = os.Remove(tmp)
		return nil, err
	}

	for _, rec := range records {
		if rec.length == 0 {
			enc := newResumeEncoder(resumeRecordFiles, rec.dir)
			if _, err := out.Write(j.seal(append(enc.buf, rec.payload...))); err != nil {
				return fail(err)
			}
		} else if _, err := io.Copy(out, io.NewSectionReader(f, rec.offset, rec.length)); err != nil {
			return fail(err)
		}
	}
	if err := out.Sync(); err != nil {
		return fail(err)
	}
	if err := out.Close(); err != nil {
		return fail(err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return nil, err
	}
	if err := os.Rename(tmp, j.path); err != nil {
		_ = os.Remove(tmp)
		return nil, err
	}
	return os.OpenFile(j.path, os.O_RDWR, 0600)
}

type resumeRecord struct {
	kind    byte
	dir     string
	tree    restic.ID
	payload []byte

	offset, length int64 // length is zero for a batch rebuilt during compaction
}

type resumeScan struct {
	records []resumeRecord
	// lastGood is the end of the last record that could be read, framedEnd
	// the end of the last record whose bytes are all there.
	lastGood, framedEnd int64
	// clean is false when an unreadable record comes before a readable one,
	// or nothing could be read: the bytes then may hold records that this
	// process cannot read, and are kept.
	clean bool
}

// readResumeRecords returns every record of f that decrypts and decodes.
// Unreadable records after the last readable one are a torn tail, such as the
// zeroed blocks a power loss can leave behind.
func readResumeRecords(f *os.File, aead cipher.AEAD) (resumeScan, error) {
	fi, err := f.Stat()
	if err != nil {
		return resumeScan{}, err
	}
	size := fi.Size()

	rd := io.NewSectionReader(f, 0, size)
	scan := resumeScan{clean: true}
	failed := false
	var header [4]byte
	var buf []byte
	for {
		start := scan.framedEnd
		if _, err := io.ReadFull(rd, header[:]); err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
				return resumeScan{}, err
			}
			break
		}
		length := int64(binary.LittleEndian.Uint32(header[:]))
		end := start + int64(len(header)) + length
		if end > size {
			break
		}
		scan.framedEnd = end

		if length > resumeRecordMaxSize {
			failed = true
			if _, err := rd.Seek(end, io.SeekStart); err != nil {
				return resumeScan{}, err
			}
			continue
		}

		buf = slices.Grow(buf[:0], int(length))[:length]
		if _, err := io.ReadFull(rd, buf); err != nil {
			return resumeScan{}, err
		}

		rec, err := openResumeRecord(aead, buf)
		if err != nil {
			debug.Log("skipping resume journal record at offset %d: %v", start, err)
			failed = true
			continue
		}
		if failed {
			scan.clean = false
		}
		rec.offset, rec.length = start, end-start
		scan.records = append(scan.records, rec)
		scan.lastGood = end
	}

	if failed && len(scan.records) == 0 {
		scan.clean = false
	}
	return scan, nil
}

func openResumeRecord(aead cipher.AEAD, sealed []byte) (resumeRecord, error) {
	nonceSize := aead.NonceSize()
	if len(sealed) < nonceSize {
		return resumeRecord{}, errors.New("record too short")
	}
	plaintext, err := aead.Open(nil, sealed[:nonceSize], sealed[nonceSize:], nil)
	if err != nil {
		return resumeRecord{}, err
	}

	if len(plaintext) < 2 {
		return resumeRecord{}, errors.New("record too short")
	}
	if plaintext[0] != resumeJournalVersion {
		return resumeRecord{}, fmt.Errorf("unknown record version %d", plaintext[0])
	}

	rec := resumeRecord{kind: plaintext[1]}
	dec := resumeDecoder{buf: plaintext[2:]}
	rec.dir = dec.string()
	switch rec.kind {
	case resumeRecordDir:
		rec.tree = dec.id()
		dec.finish()
	case resumeRecordFiles:
		rec.payload = dec.buf
	default:
		return resumeRecord{}, fmt.Errorf("unknown record type %d", rec.kind)
	}
	if dec.err != nil {
		return resumeRecord{}, dec.err
	}
	return rec, nil
}

// compactResumeRecords keeps, per directory, the newest tree that is in the
// index, a newer unindexed tree, and the latest version of each file
// recorded after the indexed tree.
func compactResumeRecords(records []resumeRecord, index blobIndex) ([]resumeRecord, bool) {
	newestIndexed := make(map[string]int)
	newest := make(map[string]int)
	for i, rec := range records {
		if rec.kind != resumeRecordDir {
			continue
		}
		newest[rec.dir] = i
		if treeIndexed(index, rec.tree) {
			newestIndexed[rec.dir] = i
		}
	}

	kept := make([]resumeRecord, 0, len(records))
	batches := make(map[string][]int)
	for i, rec := range records {
		indexed, ok := newestIndexed[rec.dir]
		if ok && i < indexed {
			continue
		}
		if rec.kind == resumeRecordDir && i != newest[rec.dir] && (!ok || i != indexed) {
			continue
		}
		if rec.kind == resumeRecordFiles {
			batches[rec.dir] = append(batches[rec.dir], len(kept))
		}
		kept = append(kept, rec)
	}

	// Work one directory at a time so only its names must be held in memory.
	changed := len(kept) != len(records)
	for _, offsets := range batches {
		seen := make(map[string]bool)
		for _, i := range slices.Backward(offsets) {
			if kept[i].discardSupersededFiles(seen) {
				changed = true
			}
		}
	}
	kept = slices.DeleteFunc(kept, func(rec resumeRecord) bool {
		return rec.kind == resumeRecordFiles && rec.length == 0 && rec.payload == nil
	})
	return kept, changed
}

// discardSupersededFiles walks a batch from newest to oldest, keeping
// the surviving nodes in their original order at the end of the slice.
func (rec *resumeRecord) discardSupersededFiles(seen map[string]bool) bool {
	nodes, err := decodeResumeFiles(rec.payload)
	if err != nil {
		return false
	}
	n := len(nodes)
	for _, node := range slices.Backward(nodes) {
		if !seen[node.Name] {
			seen[node.Name] = true
			n--
			nodes[n] = node
		}
	}
	if n == 0 {
		return false
	}
	rec.length = 0
	rec.payload = nil
	if n < len(nodes) {
		var enc resumeEncoder
		enc.files(nodes[n:])
		rec.payload = enc.buf
	}
	return true
}

func treeIndexed(index blobIndex, id restic.ID) bool {
	_, ok := index.LookupBlobSize(restic.BlobHandle{Type: restic.TreeBlob, ID: id})
	return ok
}

func (j *ResumeJournal) use(records []resumeRecord, index blobIndex) {
	for _, rec := range records {
		switch rec.kind {
		case resumeRecordDir:
			if treeIndexed(index, rec.tree) {
				j.trees[rec.dir] = rec.tree
			}
		case resumeRecordFiles:
			j.files[rec.dir] = append(j.files[rec.dir], rec.payload)
			j.written[rec.dir] = struct{}{}
		}
	}
}

// Stats returns how many directory trees and recorded files the journal
// offers.
func (j *ResumeJournal) Stats() ResumeStats {
	j.mu.Lock()
	defer j.mu.Unlock()

	stats := ResumeStats{Dirs: len(j.trees)}
	for _, payloads := range j.files {
		names := make(map[string]struct{})
		for _, payload := range payloads {
			nodes, err := decodeResumeFiles(payload)
			if err != nil {
				continue
			}
			for _, node := range nodes {
				names[node.Name] = struct{}{}
			}
		}
		stats.Files += len(names)
	}
	return stats
}

// tree returns the tree recorded for the directory at snPath, if any.
func (j *ResumeJournal) tree(snPath string) (restic.ID, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()

	id, ok := j.trees[snPath]
	return id, ok
}

// takeFiles returns the files recorded for the directory at snPath, sorted by
// name, keeping the newest record of each file. Each directory is visited
// once per backup, so the records are dropped to free their memory.
func (j *ResumeJournal) takeFiles(snPath string) []*data.Node {
	j.mu.Lock()
	payloads := j.files[snPath]
	delete(j.files, snPath)
	j.mu.Unlock()

	byName := make(map[string]*data.Node)
	for _, payload := range payloads {
		nodes, err := decodeResumeFiles(payload)
		if err != nil {
			debug.Log("skipping file records of %v: %v", snPath, err)
			continue
		}
		for _, node := range nodes {
			byName[node.Name] = node
		}
	}

	nodes := make([]*data.Node, 0, len(byName))
	for _, node := range byName {
		nodes = append(nodes, node)
	}
	sort.Slice(nodes, func(a, b int) bool { return nodes[a].Name < nodes[b].Name })
	return nodes
}

// fileDone remembers a file that was read and stored, so that the next tick can
// record it while its directory is still open.
func (j *ResumeJournal) fileDone(snPath string, node *data.Node) {
	if node == nil || node.Type != data.NodeTypeFile || len(node.Content)*len(restic.ID{}) > resumeFileMaxContentSize {
		return
	}

	dir := path.Dir(snPath)
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.broken {
		return
	}
	j.pending[dir] = append(j.pending[dir], node)
}

// dirDone records the tree of a directory once it has been handed to the
// repository. The tree may still be lost with its pack. Files of the directory
// that are not recorded yet are then only kept when earlier ticks already
// recorded some of them, or when the backup is stopped and not killed.
func (j *ResumeJournal) dirDone(snPath string, tree restic.ID) {
	j.mu.Lock()
	defer j.mu.Unlock()

	pending := j.pending[snPath]
	delete(j.pending, snPath)
	if j.broken {
		return
	}

	_, written := j.written[snPath]
	if written {
		delete(j.written, snPath)
		j.appendFiles(snPath, pending)
	}
	j.appendDir(snPath, tree)
	if !written {
		encodeFiles(snPath, pending, func(record []byte) {
			j.hold(heldFiles{dir: snPath, tree: tree, record: record})
		})
	}
}

func (j *ResumeJournal) appendDir(dir string, tree restic.ID) {
	enc := newResumeEncoder(resumeRecordDir, dir)
	enc.id(tree)
	j.append(enc.buf)
}

// heldFiles is a record of files in a finished directory that stays in memory
// until the tree of the directory is stored. Only a stop that could not store
// the tree needs it, and writing all of them would add every file of the backup
// to the journal.
type heldFiles struct {
	dir    string
	tree   restic.ID
	record []byte
}

func (j *ResumeJournal) hold(files heldFiles) {
	j.held = append(j.held, files)
	j.heldSize += len(files.record)
	if j.heldSize > resumeHeldMaxSize {
		j.appendHeld()
	}
}

func (j *ResumeJournal) dropHeld(stored func(tree restic.ID) bool) {
	j.mu.Lock()
	defer j.mu.Unlock()

	j.held = slices.DeleteFunc(j.held, func(files heldFiles) bool {
		return stored(files.tree)
	})
	j.heldSize = 0
	for _, files := range j.held {
		j.heldSize += len(files.record)
	}
}

// appendHeld records the held files. The tree of their directory is recorded
// again because files only give way to a stored tree that comes after them.
func (j *ResumeJournal) appendHeld() {
	for _, files := range j.held {
		j.append(files.record)
		j.appendDir(files.dir, files.tree)
	}
	j.held, j.heldSize = nil, 0
}

// keepFiles records every finished file that is not recorded yet and whose
// tree may not be stored, as a stop can drop the open tree packs.
func (j *ResumeJournal) keepFiles() {
	j.flushFiles()

	j.mu.Lock()
	defer j.mu.Unlock()
	j.appendHeld()
}

// flushFiles records the files finished since the last tick in directories
// that are still open.
func (j *ResumeJournal) flushFiles() {
	j.mu.Lock()
	defer j.mu.Unlock()

	if j.broken {
		return
	}

	dirs := make([]string, 0, len(j.pending))
	for dir, nodes := range j.pending {
		if len(nodes) > 0 {
			dirs = append(dirs, dir)
		}
	}
	sort.Strings(dirs)

	for _, dir := range dirs {
		j.appendFiles(dir, j.pending[dir])
		delete(j.pending, dir)
		j.written[dir] = struct{}{}
	}
}

func (j *ResumeJournal) appendFiles(dir string, nodes []*data.Node) {
	encodeFiles(dir, nodes, j.append)
}

func encodeFiles(dir string, nodes []*data.Node, save func(record []byte)) {
	for len(nodes) > 0 {
		n, size := 0, 0
		for n < len(nodes) && n < resumeRecordMaxNodes {
			size += resumeNodeSize(nodes[n])
			if n > 0 && size > resumeRecordMaxPlaintext {
				break
			}
			n++
		}

		enc := newResumeEncoder(resumeRecordFiles, dir)
		enc.files(nodes[:n])
		save(enc.buf)
		nodes = nodes[n:]
	}
}

func (j *ResumeJournal) seal(plaintext []byte) []byte {
	nonce := make([]byte, j.aead.NonceSize())
	_, _ = rand.Read(nonce)
	record := make([]byte, 4, 4+len(nonce)+len(plaintext)+j.aead.Overhead())
	record = append(record, nonce...)
	record = j.aead.Seal(record, nonce, plaintext, nil)
	binary.LittleEndian.PutUint32(record, uint32(len(record)-4))

	return record
}

func (j *ResumeJournal) append(plaintext []byte) {
	if j.broken || j.file == nil {
		return
	}

	record := j.seal(plaintext)
	end, err := j.file.Seek(0, io.SeekCurrent)
	if err == nil {
		_, err = j.file.Write(record)
	}
	if err != nil {
		debug.Log("unable to write to resume journal %v, no longer recording: %v", j.path, err)
		j.broken = true
		if end > 0 {
			_ = j.file.Truncate(end)
		}
	}
}

// Close releases the journal and keeps it for the next backup.
func (j *ResumeJournal) Close() error {
	j.mu.Lock()
	defer j.mu.Unlock()

	var err error
	if j.file != nil {
		err = j.file.Close()
		j.file = nil
	}
	if j.lock != nil {
		err = errors.Join(err, unlockResumeJournal(j.lock))
		j.lock = nil
	}
	return err
}

// Remove deletes the journal after a successful backup and releases it. It
// does nothing once the journal was closed, as the lock is no longer held.
func (j *ResumeJournal) Remove() error {
	j.mu.Lock()
	defer j.mu.Unlock()

	if j.lock == nil {
		return nil
	}
	if j.file != nil {
		_ = j.file.Close()
		j.file = nil
	}
	var err error
	for _, name := range []string{j.path, j.path + resumeTempSuffix} {
		if rerr := os.Remove(name); rerr != nil && !errors.Is(rerr, os.ErrNotExist) {
			err = errors.Join(err, rerr)
		}
	}
	err = errors.Join(err, removeResumeLock(j.lock))
	j.lock = nil
	return err
}

// SweepResumeJournals removes journals in dir that were not used for longer
// than maxAge, such as the journal of a backup whose targets changed.
func SweepResumeJournals(dir string, maxAge time.Duration, now time.Time) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			debug.Log("unable to list resume journals in %v: %v", dir, err)
		}
		return
	}

	keys := make(map[string]struct{})
	for _, entry := range entries {
		keys[strings.TrimSuffix(strings.TrimSuffix(entry.Name(), resumeLockSuffix), resumeTempSuffix)] = struct{}{}
	}

	for key := range keys {
		name := filepath.Join(dir, key)
		if !resumeJournalExpired(name, maxAge, now, true) {
			continue
		}
		lock, err := lockResumeJournal(name + resumeLockSuffix)
		if err != nil {
			continue
		}
		if !resumeJournalExpired(name, maxAge, now, false) {
			_ = unlockResumeJournal(lock)
			continue
		}
		debug.Log("removing expired resume journal %v", name)
		_ = os.Remove(name)
		_ = os.Remove(name + resumeTempSuffix)
		_ = removeResumeLock(lock)
	}
}

// resumeJournalExpired decides by the journal while it exists, else by its
// temporary file. A lock file keeps its creation time, so it only counts when
// both are gone; byLock is false once the sweep holds the lock, which may have
// created the file.
func resumeJournalExpired(name string, maxAge time.Duration, now time.Time, byLock bool) bool {
	for _, candidate := range []string{name, name + resumeTempSuffix} {
		if fi, err := os.Stat(candidate); err == nil {
			return now.Sub(fi.ModTime()) > maxAge
		}
	}
	if !byLock {
		return true
	}

	fi, err := os.Stat(name + resumeLockSuffix)
	return err == nil && now.Sub(fi.ModTime()) > maxAge
}

func removeResumeLock(lock *os.File) error {
	name := lock.Name()
	if removeLockedFiles {
		err := os.Remove(name)
		return errors.Join(err, unlockResumeJournal(lock))
	}
	err := unlockResumeJournal(lock)
	return errors.Join(err, os.Remove(name))
}

// lockResumeJournal takes the lock file of a journal without waiting. The lock
// file is never replaced while it exists, so after locking it is checked that
// another process did not remove it in the meantime.
func lockResumeJournal(name string) (*os.File, error) {
	f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	if err := tryLockFile(f); err != nil {
		_ = f.Close()
		return nil, err
	}

	locked, err := f.Stat()
	if err == nil {
		var current os.FileInfo
		current, err = os.Stat(name)
		if err == nil && !os.SameFile(locked, current) {
			err = errResumeJournalLocked
		}
	}
	if err != nil {
		_ = unlockResumeJournal(f)
		if errors.Is(err, os.ErrNotExist) {
			err = errResumeJournalLocked
		}
		return nil, err
	}
	return f, nil
}

func unlockResumeJournal(f *os.File) error {
	return f.Close()
}

type resumeEncoder struct {
	buf []byte
}

func newResumeEncoder(kind byte, dir string) *resumeEncoder {
	enc := &resumeEncoder{buf: []byte{resumeJournalVersion, kind}}
	enc.string(dir)
	return enc
}

func (e *resumeEncoder) uvarint(v uint64) {
	e.buf = binary.AppendUvarint(e.buf, v)
}

func (e *resumeEncoder) varint(v int64) {
	e.buf = binary.AppendVarint(e.buf, v)
}

func (e *resumeEncoder) string(s string) {
	e.uvarint(uint64(len(s)))
	e.buf = append(e.buf, s...)
}

func (e *resumeEncoder) id(id restic.ID) {
	e.buf = append(e.buf, id[:]...)
}

func (e *resumeEncoder) time(t time.Time) {
	e.varint(t.Unix())
	e.uvarint(uint64(t.Nanosecond()))
}

func (e *resumeEncoder) files(nodes []*data.Node) {
	e.uvarint(uint64(len(nodes)))
	for _, node := range nodes {
		e.string(node.Name)
		e.uvarint(node.Size)
		e.time(node.ModTime)
		e.time(node.ChangeTime)
		e.uvarint(node.Inode)
		e.uvarint(uint64(len(node.Content)))
		for _, id := range node.Content {
			e.id(id)
		}
	}
}

func resumeNodeSize(node *data.Node) int {
	return len(node.Name) + 6*binary.MaxVarintLen64 + len(node.Content)*len(restic.ID{})
}

type resumeDecoder struct {
	buf []byte
	err error
}

var errResumeRecordTruncated = errors.New("record truncated")

func (d *resumeDecoder) uvarint() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.buf)
	if n <= 0 {
		d.err = errResumeRecordTruncated
		return 0
	}
	d.buf = d.buf[n:]
	return v
}

func (d *resumeDecoder) varint() int64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Varint(d.buf)
	if n <= 0 {
		d.err = errResumeRecordTruncated
		return 0
	}
	d.buf = d.buf[n:]
	return v
}

func (d *resumeDecoder) bytes(n uint64) []byte {
	if d.err != nil {
		return nil
	}
	if uint64(len(d.buf)) < n {
		d.err = errResumeRecordTruncated
		return nil
	}
	b := d.buf[:n]
	d.buf = d.buf[n:]
	return b
}

func (d *resumeDecoder) string() string {
	return string(d.bytes(d.uvarint()))
}

func (d *resumeDecoder) id() restic.ID {
	var id restic.ID
	copy(id[:], d.bytes(uint64(len(id))))
	return id
}

func (d *resumeDecoder) time() time.Time {
	sec := d.varint()
	nsec := d.uvarint()
	if nsec >= uint64(time.Second) {
		d.err = errors.New("invalid nanoseconds")
	}
	return time.Unix(sec, int64(nsec))
}

func (d *resumeDecoder) finish() {
	if d.err == nil && len(d.buf) > 0 {
		d.err = errors.New("trailing data in record")
	}
}

func decodeResumeFiles(payload []byte) ([]*data.Node, error) {
	dec := resumeDecoder{buf: payload}
	count := dec.uvarint()
	if count > uint64(len(payload)) {
		return nil, errResumeRecordTruncated
	}

	nodes := make([]*data.Node, 0, count)
	for range count {
		node := &data.Node{Type: data.NodeTypeFile}
		node.Name = dec.string()
		node.Size = dec.uvarint()
		node.ModTime = dec.time()
		node.ChangeTime = dec.time()
		node.Inode = dec.uvarint()
		contents := dec.uvarint()
		if contents > uint64(len(dec.buf))/uint64(len(restic.ID{})) {
			return nil, errResumeRecordTruncated
		}
		node.Content = make(restic.IDs, contents)
		for i := range node.Content {
			node.Content[i] = dec.id()
		}
		if dec.err != nil {
			return nil, dec.err
		}
		nodes = append(nodes, node)
	}
	dec.finish()
	if dec.err != nil {
		return nil, dec.err
	}
	return nodes, nil
}
