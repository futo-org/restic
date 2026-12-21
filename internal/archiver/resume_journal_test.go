package archiver

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/restic/restic/internal/data"
	"github.com/restic/restic/internal/repository"
	"github.com/restic/restic/internal/restic"
	rtest "github.com/restic/restic/internal/test"
)

const testResumeKey = "journal"

type testTreeIndex map[restic.ID]struct{}

func newTestTreeIndex(trees ...restic.ID) testTreeIndex {
	index := make(testTreeIndex, len(trees))
	for _, id := range trees {
		index[id] = struct{}{}
	}
	return index
}

func (index testTreeIndex) LookupBlobSize(bh restic.BlobHandle) (uint, bool) {
	if _, ok := index[bh.ID]; !ok || bh.Type != restic.TreeBlob {
		return 0, false
	}
	return 1, true
}

func testResumeAEAD(t testing.TB, seed byte) cipher.AEAD {
	t.Helper()
	block, err := aes.NewCipher(bytes.Repeat([]byte{seed}, 32))
	rtest.OK(t, err)
	aead, err := cipher.NewGCM(block)
	rtest.OK(t, err)
	return aead
}

func testResumeTree(name string) restic.ID {
	return restic.Hash([]byte("tree " + name))
}

func testResumeNode(name string, size uint64) *data.Node {
	return &data.Node{
		Name:       name,
		Type:       data.NodeTypeFile,
		Size:       size,
		ModTime:    time.Unix(1700000000+int64(size), 123456789),
		ChangeTime: time.Unix(1700000500+int64(size), 999999999),
		Inode:      4242 + size,
		Content:    restic.IDs{restic.Hash([]byte(name)), restic.Hash(fmt.Appendf(nil, "%v %d", name, size))},
	}
}

func testResumeContent(count int) restic.IDs {
	content := make(restic.IDs, count)
	for i := range content {
		binary.LittleEndian.PutUint64(content[i][:], uint64(i)+1)
	}
	return content
}

func describeResumeNodes(nodes []*data.Node) []string {
	out := make([]string, 0, len(nodes))
	for _, node := range nodes {
		out = append(out, fmt.Sprintf("%v %v size=%d mtime=%d ctime=%d inode=%d content=%v",
			node.Name, node.Type, node.Size, node.ModTime.UnixNano(), node.ChangeTime.UnixNano(), node.Inode, []restic.ID(node.Content)))
	}
	return out
}

func resumeNodeNames(nodes []*data.Node) []string {
	names := make([]string, 0, len(nodes))
	for _, node := range nodes {
		names = append(names, node.Name)
	}
	return names
}

func openTestResumeJournal(t testing.TB, dir string, aead cipher.AEAD, index blobIndex) *ResumeJournal {
	t.Helper()
	j := OpenResumeJournal(dir, testResumeKey, aead, index)
	rtest.Assert(t, j != nil, "OpenResumeJournal(%v) returned nil", dir)
	return j
}

func recordResumeFiles(j *ResumeJournal, dir string, nodes ...*data.Node) {
	for _, node := range nodes {
		j.fileDone(path.Join(dir, node.Name), node)
	}
}

func sealTestResumeRecord(t testing.TB, aead cipher.AEAD, plaintext []byte) []byte {
	t.Helper()
	nonce := make([]byte, aead.NonceSize())
	_, err := rand.Read(nonce)
	rtest.OK(t, err)
	return frameTestResumeRecord(aead.Seal(slices.Clone(nonce), nonce, plaintext, nil))
}

func frameTestResumeRecord(body []byte) []byte {
	return append(binary.LittleEndian.AppendUint32(nil, uint32(len(body))), body...)
}

func testResumeDirPlaintext(dir string, tree restic.ID) []byte {
	enc := newResumeEncoder(resumeRecordDir, dir)
	enc.id(tree)
	return enc.buf
}

func testResumeFilesPlaintext(dir string, nodes ...*data.Node) []byte {
	enc := newResumeEncoder(resumeRecordFiles, dir)
	enc.files(nodes)
	return enc.buf
}

func readTestResumeJournal(t testing.TB, dir string) []byte {
	t.Helper()
	buf, err := os.ReadFile(filepath.Join(dir, testResumeKey))
	rtest.OK(t, err)
	return buf
}

func writeTestResumeJournal(t testing.TB, dir string, records ...[]byte) []byte {
	t.Helper()
	buf := bytes.Join(records, nil)
	rtest.OK(t, os.WriteFile(filepath.Join(dir, testResumeKey), buf, 0600))
	return buf
}

func hashTestResumeJournal(t testing.TB, dir string) string {
	t.Helper()
	f, err := os.Open(filepath.Join(dir, testResumeKey))
	rtest.OK(t, err)
	defer func() { rtest.OK(t, f.Close()) }()
	h := sha256.New()
	_, err = io.Copy(h, f)
	rtest.OK(t, err)
	return hex.EncodeToString(h.Sum(nil))
}

func openTestResumePlaintexts(t testing.TB, aead cipher.AEAD, buf []byte) [][]byte {
	t.Helper()
	var plaintexts [][]byte
	for len(buf) > 0 {
		rtest.Assert(t, len(buf) >= 4, "%d bytes left, too few for a length", len(buf))
		length := int(binary.LittleEndian.Uint32(buf))
		rtest.Assert(t, length >= aead.NonceSize() && length <= len(buf)-4, "record length %d does not fit %d bytes", length, len(buf)-4)
		body := buf[4 : 4+length]
		plaintext, err := aead.Open(nil, body[:aead.NonceSize()], body[aead.NonceSize():], nil)
		rtest.OK(t, err)
		plaintexts = append(plaintexts, plaintext)
		buf = buf[4+length:]
	}
	return plaintexts
}

func readTestResumeRecords(t testing.TB, dir string, aead cipher.AEAD) []resumeRecord {
	t.Helper()
	f, err := os.Open(filepath.Join(dir, testResumeKey))
	rtest.OK(t, err)
	defer func() { rtest.OK(t, f.Close()) }()
	scan, err := readResumeRecords(f, aead)
	rtest.OK(t, err)
	return scan.records
}

func describeResumeRecords(t testing.TB, records []resumeRecord) []string {
	t.Helper()
	out := make([]string, 0, len(records))
	for _, rec := range records {
		switch rec.kind {
		case resumeRecordDir:
			out = append(out, resumeDirRecord(rec.dir, rec.tree))
		case resumeRecordFiles:
			nodes, err := decodeResumeFiles(rec.payload)
			rtest.OK(t, err)
			out = append(out, resumeFilesRecord(rec.dir, resumeNodeNames(nodes)...))
		default:
			t.Fatalf("unexpected record type %d", rec.kind)
		}
	}
	return out
}

func resumeDirRecord(dir string, tree restic.ID) string {
	return fmt.Sprintf("dir %v %v", dir, tree)
}

func resumeFilesRecord(dir string, names ...string) string {
	return fmt.Sprintf("files %v %v", dir, strings.Join(names, ","))
}

func listTestResumeDir(t testing.TB, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	rtest.OK(t, err)
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func TestResumeJournalRoundTrip(t *testing.T) {
	dir := rtest.TempDir(t)
	aead := testResumeAEAD(t, 1)
	treeA, treeD := testResumeTree("a"), testResumeTree("d")
	files := []*data.Node{testResumeNode("f1", 10), testResumeNode("f2", 20)}

	j := openTestResumeJournal(t, dir, aead, newTestTreeIndex())
	rtest.Equals(t, ResumeStats{}, j.Stats())
	j.dirDone("/a", treeA)
	recordResumeFiles(j, "/b/c", files...)
	j.flushFiles()
	j.dirDone("/d", treeD)
	rtest.OK(t, j.Close())

	var headers [][2]byte
	for _, plaintext := range openTestResumePlaintexts(t, aead, readTestResumeJournal(t, dir)) {
		rtest.Assert(t, len(plaintext) >= 2, "plaintext %x has no version and type", plaintext)
		headers = append(headers, [2]byte{plaintext[0], plaintext[1]})
	}
	rtest.Equals(t, [][2]byte{{1, 1}, {1, 2}, {1, 1}}, headers)

	j = openTestResumeJournal(t, dir, aead, newTestTreeIndex(treeA))
	rtest.Equals(t, ResumeStats{Dirs: 1, Files: 2}, j.Stats())
	rtest.Equals(t, map[string]restic.ID{"/a": treeA}, j.trees)
	rtest.Equals(t, describeResumeNodes(files), describeResumeNodes(j.takeFiles("/b/c")))
	rtest.OK(t, j.Close())

	j = openTestResumeJournal(t, dir, aead, newTestTreeIndex(treeA, treeD))
	rtest.Equals(t, ResumeStats{Dirs: 2, Files: 2}, j.Stats())
	rtest.Equals(t, map[string]restic.ID{"/a": treeA, "/d": treeD}, j.trees)
	rtest.OK(t, j.Close())
}

func TestResumeJournalRepositoryKey(t *testing.T) {
	repo := repository.TestRepository(t)
	dir := rtest.TempDir(t)
	tree := testResumeTree("a")
	file := testResumeNode("f", 1)
	index := newTestTreeIndex(tree)

	j := openTestResumeJournal(t, dir, repo.Key(), index)
	j.dirDone("/a", tree)
	recordResumeFiles(j, "/b", file)
	j.flushFiles()
	rtest.OK(t, j.Close())

	j = openTestResumeJournal(t, dir, repo.Key(), index)
	rtest.Equals(t, map[string]restic.ID{"/a": tree}, j.trees)
	rtest.Equals(t, describeResumeNodes([]*data.Node{file}), describeResumeNodes(j.takeFiles("/b")))
	rtest.OK(t, j.Close())

	j = openTestResumeJournal(t, dir, repository.TestRepository(t).Key(), index)
	rtest.Equals(t, ResumeStats{}, j.Stats())
	rtest.OK(t, j.Close())
}

func TestResumeJournalHidesPaths(t *testing.T) {
	dir := rtest.TempDir(t)
	aead := testResumeAEAD(t, 1)
	tree := testResumeTree("secret")
	snPath := "/home/resume-secret-user/resume-secret-pictures"
	file := testResumeNode("resume-secret-holiday.jpg", 1)

	j := openTestResumeJournal(t, dir, aead, newTestTreeIndex())
	recordResumeFiles(j, snPath, file)
	j.flushFiles()
	j.dirDone(snPath, tree)
	rtest.OK(t, j.Close())

	buf := readTestResumeJournal(t, dir)
	rtest.Assert(t, len(buf) > 0, "journal is empty")
	for _, secret := range [][]byte{[]byte("resume-secret"), []byte("holiday"), []byte("pictures"), tree[:], file.Content[0][:]} {
		rtest.Assert(t, !bytes.Contains(buf, secret), "journal contains %q in plaintext", secret)
	}
	rtest.Equals(t, []string{testResumeKey, testResumeKey + resumeLockSuffix}, listTestResumeDir(t, dir))
}

func TestResumeJournalTornTail(t *testing.T) {
	for _, test := range []struct {
		name string
		tail func(t *testing.T, aead cipher.AEAD) []byte
	}{
		{"partial length", func(*testing.T, cipher.AEAD) []byte {
			return []byte{0x20, 0x00}
		}},
		{"length without record", func(*testing.T, cipher.AEAD) []byte {
			return append(binary.LittleEndian.AppendUint32(nil, 100), "partial"...)
		}},
		{"length beyond any record", func(*testing.T, cipher.AEAD) []byte {
			return binary.LittleEndian.AppendUint32(nil, math.MaxUint32)
		}},
		{"partial record", func(t *testing.T, aead cipher.AEAD) []byte {
			record := sealTestResumeRecord(t, aead, testResumeDirPlaintext("/lost", testResumeTree("lost")))
			return record[:len(record)-1]
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := rtest.TempDir(t)
			aead := testResumeAEAD(t, 1)
			treeA, treeC, treeLost := testResumeTree("a"), testResumeTree("c"), testResumeTree("lost")
			file := testResumeNode("f", 1)

			j := openTestResumeJournal(t, dir, aead, newTestTreeIndex())
			j.dirDone("/a", treeA)
			recordResumeFiles(j, "/b", file)
			j.flushFiles()
			rtest.OK(t, j.Close())

			good := readTestResumeJournal(t, dir)
			writeTestResumeJournal(t, dir, good, test.tail(t, aead))

			j = openTestResumeJournal(t, dir, aead, newTestTreeIndex(treeA, treeC, treeLost))
			rtest.Equals(t, map[string]restic.ID{"/a": treeA}, j.trees)
			rtest.Equals(t, describeResumeNodes([]*data.Node{file}), describeResumeNodes(j.takeFiles("/b")))
			rtest.Equals(t, good, readTestResumeJournal(t, dir), "the torn tail was not dropped")
			j.dirDone("/c", treeC)
			rtest.OK(t, j.Close())

			j = openTestResumeJournal(t, dir, aead, newTestTreeIndex(treeA, treeC, treeLost))
			rtest.Equals(t, map[string]restic.ID{"/a": treeA, "/c": treeC}, j.trees)
			rtest.Equals(t, describeResumeNodes([]*data.Node{file}), describeResumeNodes(j.takeFiles("/b")))
			rtest.OK(t, j.Close())
		})
	}
}

func TestResumeJournalSkipsUnreadableRecords(t *testing.T) {
	treeZ := testResumeTree("z")

	for _, test := range []struct {
		name string
		bad  func(t *testing.T, aead cipher.AEAD) []byte
	}{
		{"garbage", func(t *testing.T, _ cipher.AEAD) []byte {
			body := make([]byte, 80)
			_, err := rand.Read(body)
			rtest.OK(t, err)
			return frameTestResumeRecord(body)
		}},
		{"bad mac", func(t *testing.T, aead cipher.AEAD) []byte {
			record := sealTestResumeRecord(t, aead, testResumeDirPlaintext("/z", treeZ))
			record[len(record)-1] ^= 0x01
			return record
		}},
		{"unknown version", func(t *testing.T, aead cipher.AEAD) []byte {
			plaintext := testResumeDirPlaintext("/z", treeZ)
			plaintext[0] = resumeJournalVersion + 1
			return sealTestResumeRecord(t, aead, plaintext)
		}},
		{"unknown record type", func(t *testing.T, aead cipher.AEAD) []byte {
			plaintext := testResumeDirPlaintext("/z", treeZ)
			plaintext[1] = 0x7f
			return sealTestResumeRecord(t, aead, plaintext)
		}},
		{"trailing data", func(t *testing.T, aead cipher.AEAD) []byte {
			return sealTestResumeRecord(t, aead, append(testResumeDirPlaintext("/z", treeZ), 0x00))
		}},
		{"truncated tree id", func(t *testing.T, aead cipher.AEAD) []byte {
			plaintext := testResumeDirPlaintext("/z", treeZ)
			return sealTestResumeRecord(t, aead, plaintext[:len(plaintext)-1])
		}},
		{"version only", func(t *testing.T, aead cipher.AEAD) []byte {
			return sealTestResumeRecord(t, aead, []byte{resumeJournalVersion})
		}},
		{"empty", func(*testing.T, cipher.AEAD) []byte {
			return frameTestResumeRecord(nil)
		}},
		{"shorter than a nonce", func(*testing.T, cipher.AEAD) []byte {
			return frameTestResumeRecord([]byte{1, 2, 3})
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := rtest.TempDir(t)
			aead := testResumeAEAD(t, 1)
			treeA1, treeA2, treeC := testResumeTree("a1"), testResumeTree("a2"), testResumeTree("c")
			fileX, fileY := testResumeNode("x", 1), testResumeNode("y", 2)

			content := writeTestResumeJournal(t, dir,
				sealTestResumeRecord(t, aead, testResumeDirPlaintext("/a", treeA1)),
				sealTestResumeRecord(t, aead, testResumeFilesPlaintext("/a", fileX)),
				test.bad(t, aead),
				sealTestResumeRecord(t, aead, testResumeDirPlaintext("/a", treeA2)),
				sealTestResumeRecord(t, aead, testResumeFilesPlaintext("/b", fileY)),
				sealTestResumeRecord(t, aead, testResumeDirPlaintext("/c", treeC)),
			)

			j := openTestResumeJournal(t, dir, aead, newTestTreeIndex(treeA1, treeA2, treeC, treeZ))
			rtest.Equals(t, ResumeStats{Dirs: 2, Files: 1}, j.Stats())
			rtest.Equals(t, map[string]restic.ID{"/a": treeA2, "/c": treeC}, j.trees)
			rtest.Equals(t, describeResumeNodes([]*data.Node{fileY}), describeResumeNodes(j.takeFiles("/b")))
			rtest.Equals(t, 0, len(j.takeFiles("/a")))
			rtest.OK(t, j.Close())

			rtest.Equals(t, content, readTestResumeJournal(t, dir), "journal was rewritten after a load that skipped a record")
		})
	}
}

func TestResumeJournalSkipsOversizedRecord(t *testing.T) {
	dir := rtest.TempDir(t)
	aead := testResumeAEAD(t, 1)
	treeA1, treeA2, treeC := testResumeTree("a1"), testResumeTree("a2"), testResumeTree("c")
	fileX, fileY := testResumeNode("x", 1), testResumeNode("y", 2)

	f, err := os.OpenFile(filepath.Join(dir, testResumeKey), os.O_RDWR|os.O_CREATE, 0600)
	rtest.OK(t, err)
	write := func(records ...[]byte) {
		_, err := f.Write(bytes.Join(records, nil))
		rtest.OK(t, err)
	}
	write(
		sealTestResumeRecord(t, aead, testResumeDirPlaintext("/a", treeA1)),
		sealTestResumeRecord(t, aead, testResumeFilesPlaintext("/a", fileX)),
		binary.LittleEndian.AppendUint32(nil, resumeRecordMaxSize+1),
	)
	end, err := f.Seek(0, io.SeekCurrent)
	rtest.OK(t, err)
	// a sparse hole, so that the test does not write 64 MiB
	rtest.OK(t, f.Truncate(end+resumeRecordMaxSize+1))
	_, err = f.Seek(0, io.SeekEnd)
	rtest.OK(t, err)
	write(
		sealTestResumeRecord(t, aead, testResumeDirPlaintext("/a", treeA2)),
		sealTestResumeRecord(t, aead, testResumeFilesPlaintext("/b", fileY)),
		sealTestResumeRecord(t, aead, testResumeDirPlaintext("/c", treeC)),
	)
	rtest.OK(t, f.Close())
	before := hashTestResumeJournal(t, dir)

	j := openTestResumeJournal(t, dir, aead, newTestTreeIndex(treeA1, treeA2, treeC))
	rtest.Equals(t, map[string]restic.ID{"/a": treeA2, "/c": treeC}, j.trees)
	rtest.Equals(t, describeResumeNodes([]*data.Node{fileY}), describeResumeNodes(j.takeFiles("/b")))
	rtest.OK(t, j.Close())

	rtest.Equals(t, before, hashTestResumeJournal(t, dir), "journal was rewritten after a load that skipped a record")
}

func TestResumeJournalSkipsUndecodableFilesRecord(t *testing.T) {
	dir := rtest.TempDir(t)
	aead := testResumeAEAD(t, 1)
	fileX, fileY := testResumeNode("x", 1), testResumeNode("y", 2)

	truncated := testResumeFilesPlaintext("/b", fileX)
	writeTestResumeJournal(t, dir,
		sealTestResumeRecord(t, aead, truncated[:len(truncated)-1]),
		sealTestResumeRecord(t, aead, testResumeFilesPlaintext("/b", fileY)),
	)

	j := openTestResumeJournal(t, dir, aead, newTestTreeIndex())
	rtest.Equals(t, describeResumeNodes([]*data.Node{fileY}), describeResumeNodes(j.takeFiles("/b")))
	rtest.OK(t, j.Close())
}

func TestResumeJournalWrongKey(t *testing.T) {
	dir := rtest.TempDir(t)
	aead, otherAEAD := testResumeAEAD(t, 1), testResumeAEAD(t, 2)
	treeA, treeC := testResumeTree("a"), testResumeTree("c")
	file := testResumeNode("f", 1)
	index := newTestTreeIndex(treeA, treeC)

	j := openTestResumeJournal(t, dir, aead, index)
	j.dirDone("/a", treeA)
	recordResumeFiles(j, "/b", file)
	j.flushFiles()
	rtest.OK(t, j.Close())
	written := readTestResumeJournal(t, dir)

	j = openTestResumeJournal(t, dir, otherAEAD, index)
	rtest.Equals(t, ResumeStats{}, j.Stats())
	rtest.Equals(t, map[string]restic.ID{}, j.trees)
	rtest.Equals(t, 0, len(j.takeFiles("/b")))
	j.dirDone("/c", treeC)
	rtest.OK(t, j.Close())
	rtest.Assert(t, bytes.HasPrefix(readTestResumeJournal(t, dir), written), "opening with another key changed the records of the first key")

	j = openTestResumeJournal(t, dir, aead, index)
	rtest.Equals(t, map[string]restic.ID{"/a": treeA}, j.trees)
	rtest.Equals(t, describeResumeNodes([]*data.Node{file}), describeResumeNodes(j.takeFiles("/b")))
	rtest.OK(t, j.Close())
}

func TestResumeJournalLargeFilesRecords(t *testing.T) {
	t.Run("10k files", func(t *testing.T) {
		dir := rtest.TempDir(t)
		aead := testResumeAEAD(t, 1)
		nodes := make([]*data.Node, 10000)
		for i := range nodes {
			nodes[i] = testResumeNode(fmt.Sprintf("file-%05d", i), uint64(i))
		}

		j := openTestResumeJournal(t, dir, aead, newTestTreeIndex())
		recordResumeFiles(j, "/big", nodes...)
		j.flushFiles()
		rtest.OK(t, j.Close())

		total, largest := 0, 0
		for _, rec := range readTestResumeRecords(t, dir, aead) {
			rtest.Equals(t, byte(resumeRecordFiles), rec.kind)
			decoded, err := decodeResumeFiles(rec.payload)
			rtest.OK(t, err)
			rtest.Assert(t, len(decoded) <= resumeRecordMaxNodes, "record holds %d nodes", len(decoded))
			total += len(decoded)
			largest = max(largest, int(rec.length))
		}
		rtest.Equals(t, len(nodes), total)
		rtest.Assert(t, largest > 64<<10, "no record is larger than 64 KiB, largest has %d bytes", largest)

		j = openTestResumeJournal(t, dir, aead, newTestTreeIndex())
		rtest.Equals(t, ResumeStats{Files: len(nodes)}, j.Stats())
		got := j.takeFiles("/big")
		rtest.Assert(t, slices.Equal(describeResumeNodes(nodes), describeResumeNodes(got)), "takeFiles returned %d different nodes", len(got))
		rtest.OK(t, j.Close())
	})

	t.Run("plaintext budget", func(t *testing.T) {
		dir := rtest.TempDir(t)
		aead := testResumeAEAD(t, 1)
		nodes := make([]*data.Node, 400)
		for i := range nodes {
			nodes[i] = testResumeNode(fmt.Sprintf("file-%03d", i), uint64(i))
			nodes[i].Content = testResumeContent(100 + i)
		}

		j := openTestResumeJournal(t, dir, aead, newTestTreeIndex())
		recordResumeFiles(j, "/medium", nodes...)
		j.flushFiles()
		rtest.OK(t, j.Close())

		records := readTestResumeRecords(t, dir, aead)
		rtest.Assert(t, len(records) > 1, "%d nodes of %d bytes fit into one record", len(nodes), resumeRecordMaxPlaintext)
		for _, rec := range records {
			plaintext := int(rec.length) - 4 - aead.NonceSize() - aead.Overhead()
			rtest.Assert(t, plaintext <= resumeRecordMaxPlaintext, "record has %d bytes of plaintext", plaintext)
		}

		j = openTestResumeJournal(t, dir, aead, newTestTreeIndex())
		got := j.takeFiles("/medium")
		rtest.Assert(t, slices.Equal(describeResumeNodes(nodes), describeResumeNodes(got)), "takeFiles returned %d different nodes", len(got))
		rtest.OK(t, j.Close())
	})

	t.Run("one file with 6000 blobs", func(t *testing.T) {
		dir := rtest.TempDir(t)
		aead := testResumeAEAD(t, 1)
		node := testResumeNode("large", 1)
		node.Content = testResumeContent(6000)

		j := openTestResumeJournal(t, dir, aead, newTestTreeIndex())
		recordResumeFiles(j, "/large", node)
		j.flushFiles()
		rtest.OK(t, j.Close())

		records := readTestResumeRecords(t, dir, aead)
		rtest.Equals(t, 1, len(records))
		rtest.Assert(t, records[0].length > 64<<10, "record has only %d bytes", records[0].length)

		j = openTestResumeJournal(t, dir, aead, newTestTreeIndex())
		got := j.takeFiles("/large")
		rtest.Equals(t, 1, len(got))
		rtest.Equals(t, describeResumeNodes([]*data.Node{node})[0], describeResumeNodes(got)[0])
		rtest.OK(t, j.Close())
	})

	t.Run("content list over 16 MiB", func(t *testing.T) {
		dir := rtest.TempDir(t)
		aead := testResumeAEAD(t, 1)
		limit := resumeFileMaxContentSize / len(restic.ID{})
		atLimit, overLimit, small := testResumeNode("at-limit", 1), testResumeNode("over-limit", 2), testResumeNode("small", 3)
		atLimit.Content = testResumeContent(limit)
		overLimit.Content = testResumeContent(limit + 1)

		j := openTestResumeJournal(t, dir, aead, newTestTreeIndex())
		recordResumeFiles(j, "/huge", atLimit, overLimit, small)
		j.flushFiles()
		rtest.OK(t, j.Close())

		rtest.Equals(t, []string{
			resumeFilesRecord("/huge", "at-limit"),
			resumeFilesRecord("/huge", "small"),
		}, describeResumeRecords(t, readTestResumeRecords(t, dir, aead)))

		j = openTestResumeJournal(t, dir, aead, newTestTreeIndex())
		got := j.takeFiles("/huge")
		rtest.Equals(t, []string{"at-limit", "small"}, resumeNodeNames(got))
		rtest.Assert(t, slices.Equal(atLimit.Content, got[0].Content), "content of the file at the limit differs")
		rtest.OK(t, j.Close())
	})
}

func TestResumeJournalCompactsRepeatedFiles(t *testing.T) {
	dir := t.TempDir()
	aead := testResumeAEAD(t, 1)
	index := newTestTreeIndex()
	j := openTestResumeJournal(t, dir, aead, index)
	stable := testResumeNode("stable", 1)
	recordResumeFiles(j, "/other", testResumeNode("changing", 1))
	recordResumeFiles(j, "/open", stable, testResumeNode("changing", 1))
	j.flushFiles()
	rtest.OK(t, j.Close())
	initial := len(readTestResumeJournal(t, dir))
	for attempt := uint64(2); attempt <= 32; attempt++ {
		node := testResumeNode("changing", attempt)
		j = openTestResumeJournal(t, dir, aead, index)
		recordResumeFiles(j, "/open", node)
		j.flushFiles()
		rtest.OK(t, j.Close())

		j = openTestResumeJournal(t, dir, aead, index)
		rtest.Equals(t, describeResumeNodes([]*data.Node{node, stable}), describeResumeNodes(j.takeFiles("/open")))
		rtest.Equals(t, describeResumeNodes([]*data.Node{testResumeNode("changing", 1)}), describeResumeNodes(j.takeFiles("/other")))
		rtest.OK(t, j.Close())
		records := readTestResumeRecords(t, dir, aead)
		rtest.Equals(t, []string{resumeFilesRecord("/open", "stable"), resumeFilesRecord("/other", "changing"), resumeFilesRecord("/open", "changing")}, describeResumeRecords(t, records))
		rtest.Assert(t, len(readTestResumeJournal(t, dir)) < 2*initial, "journal grew with the number of attempts")
	}
}

func TestResumeJournalCompaction(t *testing.T) {
	treeA1, treeA2, treeA3 := testResumeTree("a1"), testResumeTree("a2"), testResumeTree("a3")
	treeB, treeC, treeD0, treeD1 := testResumeTree("b"), testResumeTree("c"), testResumeTree("d0"), testResumeTree("d1")
	index := newTestTreeIndex(treeA1, treeA2, treeB, treeD1)
	f0, f1, f2, f3 := testResumeNode("f0", 1), testResumeNode("f1", 2), testResumeNode("f2", 3), testResumeNode("f3", 4)
	b0, c0, s0 := testResumeNode("b0", 5), testResumeNode("c0", 6), testResumeNode("s0", 7)

	journal := []struct {
		plaintext []byte
		kept      bool
	}{
		{testResumeFilesPlaintext("/a", f0), false},
		{testResumeFilesPlaintext("/a/sub", s0), true},
		{testResumeDirPlaintext("/a", treeA1), false},
		{testResumeFilesPlaintext("/a", f1), false},
		{testResumeDirPlaintext("/b", treeB), true},
		{testResumeDirPlaintext("/a", treeA2), true},
		{testResumeFilesPlaintext("/a", f2), true},
		{testResumeDirPlaintext("/c", treeC), true},
		{testResumeFilesPlaintext("/c", c0), true},
		{testResumeDirPlaintext("/d", treeD0), false},
		{testResumeFilesPlaintext("/b", b0), true},
		{testResumeDirPlaintext("/a", treeA3), true},
		{testResumeDirPlaintext("/d", treeD1), true},
		{testResumeFilesPlaintext("/a", f3), true},
	}

	for _, test := range []struct {
		name      string
		corrupt   bool
		tornTail  bool
		compacted bool
	}{
		{"clean", false, false, true},
		{"torn tail", false, true, true},
		{"corruption in the middle", true, false, false},
		{"corruption in the middle and torn tail", true, true, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := rtest.TempDir(t)
			aead := testResumeAEAD(t, 1)

			var records, kept [][]byte
			for i, rec := range journal {
				raw := sealTestResumeRecord(t, aead, rec.plaintext)
				records = append(records, raw)
				if rec.kept {
					kept = append(kept, raw)
				}
				if test.corrupt && i == len(journal)/2 {
					records = append(records, frameTestResumeRecord(bytes.Repeat([]byte{0xaa}, 64)))
				}
			}
			if test.tornTail {
				records = append(records, binary.LittleEndian.AppendUint32(nil, 1000), []byte("torn"))
			}
			content := writeTestResumeJournal(t, dir, records...)

			j := openTestResumeJournal(t, dir, aead, index)
			rtest.Equals(t, map[string]restic.ID{"/a": treeA2, "/b": treeB, "/d": treeD1}, j.trees)
			rtest.Equals(t, []string{"f2", "f3"}, resumeNodeNames(j.takeFiles("/a")))
			rtest.Equals(t, []string{"s0"}, resumeNodeNames(j.takeFiles("/a/sub")))
			rtest.Equals(t, []string{"b0"}, resumeNodeNames(j.takeFiles("/b")))
			rtest.Equals(t, []string{"c0"}, resumeNodeNames(j.takeFiles("/c")))
			rtest.OK(t, j.Close())

			after := readTestResumeJournal(t, dir)
			switch {
			case test.compacted:
				rtest.Equals(t, bytes.Join(kept, nil), after, "journal was not compacted to the expected records")
			case test.tornTail:
				rtest.Assert(t, bytes.HasPrefix(content, after) && len(after) < len(content), "only the torn tail may be dropped")
			default:
				rtest.Equals(t, content, after, "journal was rewritten after a load that skipped a record")
			}
			_, err := os.Stat(filepath.Join(dir, testResumeKey+resumeTempSuffix))
			rtest.Assert(t, errors.Is(err, os.ErrNotExist), "temp file was left behind: %v", err)

			j = openTestResumeJournal(t, dir, aead, index)
			rtest.OK(t, j.Close())
			rtest.Equals(t, after, readTestResumeJournal(t, dir), "a second open changed the journal")
		})
	}
}

func TestResumeJournalLock(t *testing.T) {
	dir := rtest.TempDir(t)
	aead := testResumeAEAD(t, 1)
	tree := testResumeTree("a")
	index := newTestTreeIndex(tree)

	holder := openTestResumeJournal(t, dir, aead, index)
	holder.dirDone("/a", tree)
	torn := writeTestResumeJournal(t, dir, readTestResumeJournal(t, dir), []byte{0x01, 0x02})

	rtest.Assert(t, OpenResumeJournal(dir, testResumeKey, aead, index) == nil, "a locked journal was opened a second time")
	rtest.Equals(t, torn, readTestResumeJournal(t, dir), "a run without the lock changed the journal")

	other := OpenResumeJournal(dir, "other", aead, index)
	rtest.Assert(t, other != nil, "the lock of one journal blocked another journal")
	rtest.OK(t, other.Close())

	rtest.OK(t, holder.Close())
	rtest.Equals(t, torn, readTestResumeJournal(t, dir), "closing changed the journal")

	next := openTestResumeJournal(t, dir, aead, index)
	rtest.Equals(t, map[string]restic.ID{"/a": tree}, next.trees)
	rtest.Assert(t, OpenResumeJournal(dir, testResumeKey, aead, index) == nil, "a reopened journal was not locked")
	rtest.OK(t, next.Close())
}

func TestResumeJournalRemove(t *testing.T) {
	dir := rtest.TempDir(t)
	aead := testResumeAEAD(t, 1)
	tree := testResumeTree("a")
	index := newTestTreeIndex(tree)

	holder := openTestResumeJournal(t, dir, aead, index)
	holder.dirDone("/a", tree)
	rtest.Assert(t, OpenResumeJournal(dir, testResumeKey, aead, index) == nil, "a locked journal was opened a second time")
	rtest.Equals(t, []string{testResumeKey, testResumeKey + resumeLockSuffix}, listTestResumeDir(t, dir))

	rtest.OK(t, holder.Remove())
	rtest.Equals(t, []string(nil), listTestResumeDir(t, dir))

	holder.dirDone("/b", tree)
	recordResumeFiles(holder, "/c", testResumeNode("f", 1))
	holder.flushFiles()
	rtest.OK(t, holder.Close())
	rtest.Equals(t, []string(nil), listTestResumeDir(t, dir), "records after Remove recreated the journal")

	next := openTestResumeJournal(t, dir, aead, index)
	rtest.Equals(t, ResumeStats{}, next.Stats())
	rtest.OK(t, next.Close())
}

func TestResumeJournalUnusable(t *testing.T) {
	dir := rtest.TempDir(t)
	aead := testResumeAEAD(t, 1)
	journal := filepath.Join(dir, testResumeKey)

	rtest.OK(t, os.Mkdir(journal, 0700))
	rtest.Assert(t, OpenResumeJournal(dir, testResumeKey, aead, newTestTreeIndex()) == nil, "a directory was used as journal")
	rtest.OK(t, os.Remove(journal))

	j := openTestResumeJournal(t, dir, aead, newTestTreeIndex())
	rtest.OK(t, j.Close())

	notADir := filepath.Join(dir, "file")
	rtest.OK(t, os.WriteFile(notADir, nil, 0600))
	rtest.Assert(t, OpenResumeJournal(filepath.Join(notADir, "resume"), testResumeKey, aead, newTestTreeIndex()) == nil, "a journal below a file was opened")
}

func TestResumeGroupKey(t *testing.T) {
	cwd, err := os.Getwd()
	rtest.OK(t, err)
	host := func(name string) *string { return &name }

	for _, test := range []struct {
		name string
		a, b ResumeGroup
		same bool
	}{
		{"paths, same targets", ResumeGroup{Paths: []string{"/data", "/home"}}, ResumeGroup{Paths: []string{"/data", "/home"}}, true},
		{"paths, other targets", ResumeGroup{Paths: []string{"/data", "/home"}}, ResumeGroup{Paths: []string{"/data", "/srv"}}, false},
		{"paths, added target", ResumeGroup{Paths: []string{"/data"}}, ResumeGroup{Paths: []string{"/data", "/home"}}, false},
		{"paths, order", ResumeGroup{Paths: []string{"/home", "/data"}}, ResumeGroup{Paths: []string{"/data", "/home"}}, true},
		{"paths, duplicates", ResumeGroup{Paths: []string{"/data", "/home", "/data"}}, ResumeGroup{Paths: []string{"/data", "/home"}}, true},
		{"paths, relative", ResumeGroup{Paths: []string{"data"}}, ResumeGroup{Paths: []string{filepath.Join(cwd, "data")}}, true},
		{"paths, unclean", ResumeGroup{Paths: []string{"/srv/./x/../data/"}}, ResumeGroup{Paths: []string{"/srv/data"}}, true},
		{"host, same host", ResumeGroup{Host: host("laptop")}, ResumeGroup{Host: host("laptop")}, true},
		{"host, other host", ResumeGroup{Host: host("laptop")}, ResumeGroup{Host: host("desktop")}, false},
		{"host and paths, other host", ResumeGroup{Host: host("laptop"), Paths: []string{"/data"}}, ResumeGroup{Host: host("desktop"), Paths: []string{"/data"}}, false},
		{"host and paths, other targets", ResumeGroup{Host: host("laptop"), Paths: []string{"/data"}}, ResumeGroup{Host: host("laptop"), Paths: []string{"/srv"}}, false},
		{"grouping by host", ResumeGroup{Paths: []string{"/data"}}, ResumeGroup{Host: host("laptop"), Paths: []string{"/data"}}, false},
		{"empty host", ResumeGroup{Host: host("")}, ResumeGroup{}, false},
		{"host is not a path", ResumeGroup{Host: host("/data")}, ResumeGroup{Paths: []string{"/data"}}, false},
		{"tags, order and duplicates", ResumeGroup{Tags: []string{"b", "a", "a"}}, ResumeGroup{Tags: []string{"a", "b"}}, true},
		{"tags, other tags", ResumeGroup{Tags: []string{"a"}}, ResumeGroup{Tags: []string{"a", "b"}}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			a, b := test.a.Key(), test.b.Key()
			rtest.Assert(t, (a == b) == test.same, "keys of %+v and %+v: %v and %v, want same=%v", test.a, test.b, a, b, test.same)
		})
	}

	paths, tags := []string{"/b", "/a", "/a"}, []string{"y", "x"}
	key := ResumeGroup{Paths: paths, Tags: tags}.Key()
	rtest.Equals(t, []string{"/b", "/a", "/a"}, paths)
	rtest.Equals(t, []string{"y", "x"}, tags)
	_, err = hex.DecodeString(key)
	rtest.Assert(t, err == nil && len(key) == 2*sha256.Size, "key %q is not a hex sha256", key)
}

func TestSweepResumeJournals(t *testing.T) {
	const maxAge = 30 * 24 * time.Hour
	now := time.Now()
	old, recent := now.Add(-31*24*time.Hour), now.Add(-time.Hour)

	for _, test := range []struct {
		name  string
		files map[string]time.Time
		kept  []string
	}{
		{"old journal", map[string]time.Time{"k": old, "k.lock": old}, nil},
		{"recent journal", map[string]time.Time{"k": recent, "k.lock": recent}, []string{"k", "k.lock"}},
		{"old journal with a recent lock file", map[string]time.Time{"k": old, "k.lock": recent}, nil},
		{"recent journal with an old lock file", map[string]time.Time{"k": recent, "k.lock": old}, []string{"k", "k.lock"}},
		{"old journal with a temp file", map[string]time.Time{"k": old, "k.lock": old, "k.tmp": recent}, nil},
		{"old journal without lock file", map[string]time.Time{"k": old}, nil},
		{"old lock file without journal", map[string]time.Time{"k.lock": old}, nil},
		{"recent lock file without journal", map[string]time.Time{"k.lock": recent}, []string{"k.lock"}},
		{"old temp and lock file without journal", map[string]time.Time{"k.tmp": old, "k.lock": old}, nil},
		{"recent temp file without journal", map[string]time.Time{"k.tmp": recent}, []string{"k.tmp"}},
		{"old temp file without journal", map[string]time.Time{"k.tmp": old}, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := rtest.TempDir(t)
			for name, mtime := range test.files {
				file := filepath.Join(dir, name)
				rtest.OK(t, os.WriteFile(file, []byte("x"), 0600))
				rtest.OK(t, os.Chtimes(file, mtime, mtime))
			}

			SweepResumeJournals(dir, maxAge, now)
			rtest.Equals(t, test.kept, listTestResumeDir(t, dir))
		})
	}

	t.Run("missing directory", func(t *testing.T) {
		dir := filepath.Join(rtest.TempDir(t), "resume")
		SweepResumeJournals(dir, maxAge, now)
		_, err := os.Stat(dir)
		rtest.Assert(t, errors.Is(err, os.ErrNotExist), "sweep created %v: %v", dir, err)
	})
}

func TestSweepResumeJournalsOfOtherTargets(t *testing.T) {
	const maxAge = 30 * 24 * time.Hour
	dir := rtest.TempDir(t)
	aead := testResumeAEAD(t, 1)
	tree := testResumeTree("a")
	index := newTestTreeIndex(tree)
	orphanKey := ResumeGroup{Paths: []string{"/old-target"}}.Key()
	recentKey := ResumeGroup{Paths: []string{"/recent-target"}}.Key()
	busyKey := ResumeGroup{Paths: []string{"/busy-target"}}.Key()
	currentKey := ResumeGroup{Paths: []string{"/new-target"}}.Key()
	old := time.Now().Add(-31 * 24 * time.Hour)

	for _, key := range []string{orphanKey, recentKey} {
		j := OpenResumeJournal(dir, key, aead, index)
		rtest.Assert(t, j != nil, "OpenResumeJournal(%v) returned nil", key)
		j.dirDone("/a", tree)
		rtest.OK(t, j.Close())
	}
	busy := OpenResumeJournal(dir, busyKey, aead, index)
	rtest.Assert(t, busy != nil, "OpenResumeJournal(%v) returned nil", busyKey)
	busy.dirDone("/a", tree)
	for _, name := range []string{orphanKey, orphanKey + resumeLockSuffix, busyKey, busyKey + resumeLockSuffix} {
		rtest.OK(t, os.Chtimes(filepath.Join(dir, name), old, old))
	}

	SweepResumeJournals(dir, maxAge, time.Now())
	current := OpenResumeJournal(dir, currentKey, aead, index)
	rtest.Assert(t, current != nil, "OpenResumeJournal(%v) returned nil", currentKey)
	rtest.OK(t, current.Close())

	want := []string{busyKey, busyKey + resumeLockSuffix, currentKey, currentKey + resumeLockSuffix, recentKey, recentKey + resumeLockSuffix}
	slices.Sort(want)
	rtest.Equals(t, want, listTestResumeDir(t, dir))

	rtest.OK(t, busy.Close())
	SweepResumeJournals(dir, maxAge, time.Now())
	want = []string{currentKey, currentKey + resumeLockSuffix, recentKey, recentKey + resumeLockSuffix}
	slices.Sort(want)
	rtest.Equals(t, want, listTestResumeDir(t, dir))
}

func TestResumeJournalOpenRefreshesMtime(t *testing.T) {
	dir := rtest.TempDir(t)
	aead := testResumeAEAD(t, 1)
	journal := filepath.Join(dir, testResumeKey)

	j := openTestResumeJournal(t, dir, aead, newTestTreeIndex())
	rtest.OK(t, j.Close())
	old := time.Now().Add(-31 * 24 * time.Hour)
	rtest.OK(t, os.Chtimes(journal, old, old))

	j = openTestResumeJournal(t, dir, aead, newTestTreeIndex())
	rtest.OK(t, j.Close())
	SweepResumeJournals(dir, 30*24*time.Hour, time.Now())

	_, err := os.Stat(journal)
	rtest.OK(t, err)
}

func TestResumeJournalTakeFiles(t *testing.T) {
	dir := rtest.TempDir(t)
	aead := testResumeAEAD(t, 1)
	tree := testResumeTree("t")
	b1, a1, c1, a2, x1 := testResumeNode("b", 1), testResumeNode("a", 2), testResumeNode("c", 3), testResumeNode("a", 4), testResumeNode("x", 5)

	j := openTestResumeJournal(t, dir, aead, newTestTreeIndex())
	recordResumeFiles(j, "/d", b1, a1)
	j.flushFiles()
	recordResumeFiles(j, "/d", c1, a2)
	recordResumeFiles(j, "/e", x1)
	j.flushFiles()
	j.dirDone("/t", tree)
	rtest.OK(t, j.Close())

	j = openTestResumeJournal(t, dir, aead, newTestTreeIndex(tree))
	rtest.Equals(t, describeResumeNodes([]*data.Node{a2, b1, c1}), describeResumeNodes(j.takeFiles("/d")))
	rtest.Equals(t, 0, len(j.takeFiles("/d")))
	rtest.Equals(t, describeResumeNodes([]*data.Node{x1}), describeResumeNodes(j.takeFiles("/e")))
	rtest.Equals(t, 0, len(j.takeFiles("/t")))
	rtest.Equals(t, 0, len(j.takeFiles("/missing")))
	rtest.OK(t, j.Close())
}

func TestResumeJournalVirtualTree(t *testing.T) {
	dir := rtest.TempDir(t)
	aead := testResumeAEAD(t, 1)
	a, b, c := testResumeNode("a", 1), testResumeNode("b", 2), testResumeNode("c", 3)
	parentB := testResumeNode("b", 20)

	j := openTestResumeJournal(t, dir, aead, newTestTreeIndex())
	recordResumeFiles(j, "/d", c, a)
	j.flushFiles()
	recordResumeFiles(j, "/d", b)
	j.flushFiles()
	rtest.OK(t, j.Close())

	j = openTestResumeJournal(t, dir, aead, newTestTreeIndex())
	defer func() { rtest.OK(t, j.Close()) }()
	arch := &Archiver{Resume: j}

	resumed := arch.resumedTrees(t.Context(), "/d", nil)
	rtest.Equals(t, 1, len(resumed))
	var names []string
	for item := range resumed[0] {
		rtest.OK(t, item.Error)
		names = append(names, item.Node.Name)
	}
	rtest.Equals(t, []string{"a", "b", "c"}, names)

	parent := data.TreeNodeIterator(func(yield func(data.NodeOrError) bool) {
		yield(data.NodeOrError{Node: parentB})
	})
	finder := newPreviousFinder(parent, resumed)
	defer finder.Close()
	for _, test := range []struct {
		name     string
		previous *data.Node
		resumed  []*data.Node
	}{
		{"a", nil, []*data.Node{a}},
		{"b", parentB, []*data.Node{b}},
		{"c", nil, []*data.Node{c}},
		{"d", nil, nil},
	} {
		previous, resumedNodes, err := finder.Find(test.name)
		rtest.OK(t, err)
		rtest.Equals(t, describeResumeNodes(nonNilResumeNodes(test.previous)), describeResumeNodes(nonNilResumeNodes(previous)), "previous node of "+test.name)
		rtest.Equals(t, describeResumeNodes(test.resumed), describeResumeNodes(resumedNodes), "resumed nodes of "+test.name)
	}

	rtest.Equals(t, 0, len(arch.resumedTrees(t.Context(), "/d", nil)))
}

func nonNilResumeNodes(node *data.Node) []*data.Node {
	if node == nil {
		return nil
	}
	return []*data.Node{node}
}

func TestResumeJournalFileAndDirDone(t *testing.T) {
	dir := rtest.TempDir(t)
	aead := testResumeAEAD(t, 1)
	treeQuick, treeSlow, treeEmpty, treeTick := testResumeTree("quick"), testResumeTree("slow"), testResumeTree("empty"), testResumeTree("tick")

	j := openTestResumeJournal(t, dir, aead, newTestTreeIndex())
	recordResumeFiles(j, "/quick", testResumeNode("a", 1), testResumeNode("b", 2))
	j.dirDone("/quick", treeQuick)

	recordResumeFiles(j, "/slow", testResumeNode("a", 3))
	j.flushFiles()
	recordResumeFiles(j, "/slow", testResumeNode("b", 4))
	j.dirDone("/slow", treeSlow)

	j.dirDone("/empty", treeEmpty)

	recordResumeFiles(j, "/tick", testResumeNode("a", 5))
	j.flushFiles()
	j.dirDone("/tick", treeTick)

	recordResumeFiles(j, "/open", testResumeNode("x", 6))
	j.fileDone("/open/sub", &data.Node{Name: "sub", Type: data.NodeTypeDir})
	j.fileDone("/open/link", &data.Node{Name: "link", Type: data.NodeTypeSymlink, LinkTarget: "x"})
	j.fileDone("/open/failed", nil)
	j.flushFiles()
	j.flushFiles()
	rtest.OK(t, j.Close())

	rtest.Equals(t, []string{
		resumeDirRecord("/quick", treeQuick),
		resumeFilesRecord("/slow", "a"),
		resumeFilesRecord("/slow", "b"),
		resumeDirRecord("/slow", treeSlow),
		resumeDirRecord("/empty", treeEmpty),
		resumeFilesRecord("/tick", "a"),
		resumeDirRecord("/tick", treeTick),
		resumeFilesRecord("/open", "x"),
	}, describeResumeRecords(t, readTestResumeRecords(t, dir, aead)))

	j = openTestResumeJournal(t, dir, aead, newTestTreeIndex(treeQuick, treeEmpty, treeTick))
	rtest.Equals(t, ResumeStats{Dirs: 3, Files: 3}, j.Stats())
	rtest.Equals(t, []string{"a", "b"}, resumeNodeNames(j.takeFiles("/slow")))
	rtest.Equals(t, []string{"x"}, resumeNodeNames(j.takeFiles("/open")))
	rtest.Equals(t, 0, len(j.takeFiles("/tick")))
	rtest.OK(t, j.Close())
}

func TestResumeJournalConcurrentFileDone(t *testing.T) {
	dir := rtest.TempDir(t)
	aead := testResumeAEAD(t, 1)
	const workers, files = 8, 200

	j := openTestResumeJournal(t, dir, aead, newTestTreeIndex())
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for i := range files {
				j.fileDone(fmt.Sprintf("/w%d/f%03d", w, i), testResumeNode(fmt.Sprintf("f%03d", i), uint64(i)))
			}
		})
	}
	wg.Go(func() {
		for range 50 {
			j.flushFiles()
		}
	})
	wg.Wait()
	j.flushFiles()
	rtest.OK(t, j.Close())

	j = openTestResumeJournal(t, dir, aead, newTestTreeIndex())
	rtest.Equals(t, ResumeStats{Files: workers * files}, j.Stats())
	for w := range workers {
		rtest.Equals(t, files, len(j.takeFiles(fmt.Sprintf("/w%d", w))), fmt.Sprintf("files of /w%d", w))
	}
	rtest.OK(t, j.Close())
}

func TestResumeJournalZeroedTail(t *testing.T) {
	treeA1, treeA2, treeB, treeC := testResumeTree("a1"), testResumeTree("a2"), testResumeTree("b"), testResumeTree("c")
	fileX, fileY := testResumeNode("x", 1), testResumeNode("y", 2)
	index := newTestTreeIndex(treeA1, treeA2, treeB, treeC)

	for _, tail := range []struct {
		name  string
		bytes []byte
	}{
		{"zeroed block", make([]byte, 4096)},
		{"zeroed blocks and a partial length", make([]byte, 2*4096+3)},
		{"length of a record whose blocks were zeroed", append(binary.LittleEndian.AppendUint32(nil, 100), make([]byte, 4096)...)},
	} {
		for _, test := range []struct {
			name    string
			dropped bool
		}{
			{"compacted", true},
			{"nothing to compact", false},
		} {
			t.Run(tail.name+"/"+test.name, func(t *testing.T) {
				dir := rtest.TempDir(t)
				aead := testResumeAEAD(t, 1)

				var records [][]byte
				if test.dropped {
					records = append(records,
						sealTestResumeRecord(t, aead, testResumeDirPlaintext("/a", treeA1)),
						sealTestResumeRecord(t, aead, testResumeFilesPlaintext("/a", fileX)),
					)
				}
				kept := [][]byte{
					sealTestResumeRecord(t, aead, testResumeDirPlaintext("/a", treeA2)),
					sealTestResumeRecord(t, aead, testResumeDirPlaintext("/b", treeB)),
					sealTestResumeRecord(t, aead, testResumeFilesPlaintext("/b", fileY)),
				}
				writeTestResumeJournal(t, dir, append(append(records, kept...), tail.bytes)...)

				j := openTestResumeJournal(t, dir, aead, index)
				rtest.Equals(t, map[string]restic.ID{"/a": treeA2, "/b": treeB}, j.trees)
				rtest.Equals(t, bytes.Join(kept, nil), readTestResumeJournal(t, dir), "zeroed tail was not dropped")
				j.dirDone("/c", treeC)
				rtest.OK(t, j.Close())

				j = openTestResumeJournal(t, dir, aead, index)
				rtest.Equals(t, map[string]restic.ID{"/a": treeA2, "/b": treeB, "/c": treeC}, j.trees)
				rtest.Equals(t, describeResumeNodes([]*data.Node{fileY}), describeResumeNodes(j.takeFiles("/b")))
				rtest.OK(t, j.Close())
			})
		}
	}
}

func TestResumeJournalWrongKeyLeavesJournalUntouched(t *testing.T) {
	treeA, treeB := testResumeTree("a"), testResumeTree("b")
	file := testResumeNode("f", 1)
	index := newTestTreeIndex(treeA)

	for _, test := range []struct {
		name string
		tail []byte
		cut  int
	}{
		{"records only", nil, 0},
		{"zeroed tail", make([]byte, 4096), 0},
		{"torn tail", []byte{0x20, 0x00}, 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := rtest.TempDir(t)
			aead, otherAEAD := testResumeAEAD(t, 1), testResumeAEAD(t, 2)

			content := writeTestResumeJournal(t, dir,
				sealTestResumeRecord(t, aead, testResumeDirPlaintext("/a", treeA)),
				sealTestResumeRecord(t, aead, testResumeFilesPlaintext("/a", file)),
				sealTestResumeRecord(t, aead, testResumeDirPlaintext("/b", treeB)),
				test.tail,
			)
			want := content[:len(content)-test.cut]

			j := openTestResumeJournal(t, dir, otherAEAD, index)
			rtest.Equals(t, ResumeStats{}, j.Stats())
			rtest.Equals(t, want, readTestResumeJournal(t, dir), "opening with another key changed the journal")
			rtest.OK(t, j.Close())
			rtest.Equals(t, want, readTestResumeJournal(t, dir), "closing changed the journal")

			j = openTestResumeJournal(t, dir, otherAEAD, index)
			rtest.OK(t, j.Close())
			rtest.Equals(t, want, readTestResumeJournal(t, dir), "opening with another key twice changed the journal")
		})
	}
}

func TestResumeJournalReadError(t *testing.T) {
	dir := rtest.TempDir(t)
	aead := testResumeAEAD(t, 1)

	j := openTestResumeJournal(t, dir, aead, newTestTreeIndex())
	j.dirDone("/a", testResumeTree("a"))
	rtest.OK(t, j.Close())

	f, err := os.OpenFile(filepath.Join(dir, testResumeKey), os.O_WRONLY, 0)
	rtest.OK(t, err)
	defer func() { rtest.OK(t, f.Close()) }()

	_, err = readResumeRecords(f, aead)
	rtest.Assert(t, err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF), "reading a write-only journal returned %v, want the read error", err)
}

func TestResumeJournalRepeatedFailuresStayBounded(t *testing.T) {
	dir := rtest.TempDir(t)
	aead := testResumeAEAD(t, 1)
	treeIndexed := testResumeTree("indexed")
	index := newTestTreeIndex(treeIndexed)
	treeA := func(run int) restic.ID { return testResumeTree(fmt.Sprintf("a%d", run)) }
	treeB := func(run int) restic.ID { return testResumeTree(fmt.Sprintf("b%d", run)) }

	j := openTestResumeJournal(t, dir, aead, index)
	j.dirDone("/a", treeIndexed)
	j.dirDone("/b", treeB(0))
	rtest.OK(t, j.Close())

	const runs = 20
	for run := 1; run <= runs; run++ {
		j := openTestResumeJournal(t, dir, aead, index)
		rtest.Equals(t, map[string]restic.ID{"/a": treeIndexed}, j.trees)
		j.dirDone("/a", treeA(run))
		j.dirDone("/b", treeB(run))
		rtest.OK(t, j.Close())

		records := readTestResumeRecords(t, dir, aead)
		rtest.Assert(t, len(records) <= 5, "run %d left %d records: %v", run, len(records), describeResumeRecords(t, records))
	}

	j = openTestResumeJournal(t, dir, aead, index)
	rtest.OK(t, j.Close())
	rtest.Equals(t, []string{
		resumeDirRecord("/a", treeIndexed),
		resumeDirRecord("/a", treeA(runs)),
		resumeDirRecord("/b", treeB(runs)),
	}, describeResumeRecords(t, readTestResumeRecords(t, dir, aead)))
}

func TestResumeJournalRetriedDirectoryRecordsNewFiles(t *testing.T) {
	dir := rtest.TempDir(t)
	aead := testResumeAEAD(t, 1)
	treeD1, treeD2, treeE := testResumeTree("d1"), testResumeTree("d2"), testResumeTree("e")
	f1, f2, g := testResumeNode("f1", 1), testResumeNode("f2", 2), testResumeNode("g", 3)
	index := newTestTreeIndex()

	j := openTestResumeJournal(t, dir, aead, index)
	recordResumeFiles(j, "/d", f1)
	j.flushFiles()
	j.dirDone("/d", treeD1)
	rtest.OK(t, j.Close())

	j = openTestResumeJournal(t, dir, aead, index)
	rtest.Equals(t, []string{"f1"}, resumeNodeNames(j.takeFiles("/d")))
	recordResumeFiles(j, "/d", f2)
	j.dirDone("/d", treeD2)
	recordResumeFiles(j, "/e", g)
	j.dirDone("/e", treeE)
	rtest.OK(t, j.Close())

	rtest.Equals(t, []string{
		resumeFilesRecord("/d", "f1"),
		resumeDirRecord("/d", treeD1),
		resumeFilesRecord("/d", "f2"),
		resumeDirRecord("/d", treeD2),
		resumeDirRecord("/e", treeE),
	}, describeResumeRecords(t, readTestResumeRecords(t, dir, aead)))

	j = openTestResumeJournal(t, dir, aead, index)
	rtest.Equals(t, describeResumeNodes([]*data.Node{f1, f2}), describeResumeNodes(j.takeFiles("/d")))
	rtest.Equals(t, 0, len(j.takeFiles("/e")))
	rtest.OK(t, j.Close())
}

func TestResumeJournalRemoveAfterClose(t *testing.T) {
	dir := rtest.TempDir(t)
	aead := testResumeAEAD(t, 1)
	tree := testResumeTree("a")
	index := newTestTreeIndex(tree)
	files := []string{testResumeKey, testResumeKey + resumeLockSuffix}

	j := openTestResumeJournal(t, dir, aead, index)
	j.dirDone("/a", tree)
	rtest.OK(t, j.Close())
	content := readTestResumeJournal(t, dir)

	rtest.OK(t, j.Remove())
	rtest.Equals(t, files, listTestResumeDir(t, dir))
	rtest.Equals(t, content, readTestResumeJournal(t, dir))

	holder := openTestResumeJournal(t, dir, aead, index)
	rtest.OK(t, j.Remove())
	rtest.Equals(t, files, listTestResumeDir(t, dir))
	rtest.Assert(t, OpenResumeJournal(dir, testResumeKey, aead, index) == nil, "Remove of a closed journal released the lock of the next holder")
	rtest.Equals(t, map[string]restic.ID{"/a": tree}, holder.trees)
	rtest.OK(t, holder.Remove())
	rtest.Equals(t, []string(nil), listTestResumeDir(t, dir))
	rtest.OK(t, holder.Remove())
}

func TestResumeJournalRemoveDeletesTempFile(t *testing.T) {
	dir := rtest.TempDir(t)
	aead := testResumeAEAD(t, 1)
	rtest.OK(t, os.WriteFile(filepath.Join(dir, testResumeKey+resumeTempSuffix), []byte("interrupted rewrite"), 0600))

	j := openTestResumeJournal(t, dir, aead, newTestTreeIndex())
	rtest.OK(t, j.Remove())
	rtest.Equals(t, []string(nil), listTestResumeDir(t, dir))
}

func TestResumeJournalStatsCountsFilesOnce(t *testing.T) {
	dir := rtest.TempDir(t)
	aead := testResumeAEAD(t, 1)

	j := openTestResumeJournal(t, dir, aead, newTestTreeIndex())
	recordResumeFiles(j, "/d", testResumeNode("f", 1), testResumeNode("g", 2))
	j.flushFiles()
	recordResumeFiles(j, "/d", testResumeNode("f", 3))
	recordResumeFiles(j, "/e", testResumeNode("f", 4))
	j.flushFiles()
	rtest.OK(t, j.Close())

	j = openTestResumeJournal(t, dir, aead, newTestTreeIndex())
	rtest.Equals(t, ResumeStats{Files: 3}, j.Stats())
	rtest.Equals(t, []string{"f", "g"}, resumeNodeNames(j.takeFiles("/d")))
	rtest.OK(t, j.Close())
}

func TestResumeJournalStopsRecordingAfterWriteFailure(t *testing.T) {
	j := openTestResumeJournal(t, rtest.TempDir(t), testResumeAEAD(t, 1), newTestTreeIndex())
	rtest.Assert(t, j.Recording(), "a new journal does not record")

	rtest.OK(t, j.file.Close())
	j.dirDone("/dir", testResumeTree("dir"))
	rtest.Assert(t, !j.Recording(), "the journal still records after a failed write")
	_ = j.Close()
}

func TestResumeJournalHeldDirs(t *testing.T) {
	tree1, tree2, tree3, treeOpen := testResumeTree("1"), testResumeTree("2"), testResumeTree("3"), testResumeTree("open")
	finishDirs := func(j *ResumeJournal) {
		recordResumeFiles(j, "/1", testResumeNode("a", 1), testResumeNode("b", 2))
		j.dirDone("/1", tree1)
		recordResumeFiles(j, "/2", testResumeNode("c", 3))
		j.dirDone("/2", tree2)
	}
	finished := []string{resumeDirRecord("/1", tree1), resumeDirRecord("/2", tree2)}
	kept := []string{
		resumeFilesRecord("/1", "a,b"),
		resumeDirRecord("/1", tree1),
		resumeFilesRecord("/2", "c"),
		resumeDirRecord("/2", tree2),
	}

	for _, test := range []struct {
		name string
		run  func(j *ResumeJournal)
		want []string
	}{
		{"killed", finishDirs, finished},
		{"stopped", func(j *ResumeJournal) {
			finishDirs(j)
			j.keepFiles()
			j.keepFiles()
		}, append(slices.Clone(finished), kept...)},
		{"stopped after the trees were stored", func(j *ResumeJournal) {
			finishDirs(j)
			j.dropHeld(func(restic.ID) bool { return true })
			j.keepFiles()
		}, finished},
		{"stopped after one of the trees was stored", func(j *ResumeJournal) {
			finishDirs(j)
			j.dropHeld(tree1.Equal)
			j.keepFiles()
		}, append(slices.Clone(finished), kept[2:]...)},
		{"files that are recorded anyway", func(j *ResumeJournal) {
			recordResumeFiles(j, "/open", testResumeNode("a", 1))
			j.flushFiles()
			recordResumeFiles(j, "/open", testResumeNode("b", 2))
			j.dirDone("/open", treeOpen)
			j.dirDone("/empty", tree3)
			recordResumeFiles(j, "/", testResumeNode("c", 3))
			j.keepFiles()
		}, []string{
			resumeFilesRecord("/open", "a"),
			resumeFilesRecord("/open", "b"),
			resumeDirRecord("/open", treeOpen),
			resumeDirRecord("/empty", tree3),
			resumeFilesRecord("/", "c"),
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := rtest.TempDir(t)
			aead := testResumeAEAD(t, 1)
			j := openTestResumeJournal(t, dir, aead, newTestTreeIndex())
			test.run(j)
			rtest.OK(t, j.Close())
			rtest.Equals(t, test.want, describeResumeRecords(t, readTestResumeRecords(t, dir, aead)))
		})
	}

	t.Run("compaction", func(t *testing.T) {
		dir := rtest.TempDir(t)
		aead := testResumeAEAD(t, 1)
		j := openTestResumeJournal(t, dir, aead, newTestTreeIndex())
		finishDirs(j)
		j.keepFiles()
		rtest.OK(t, j.Close())

		j = openTestResumeJournal(t, dir, aead, newTestTreeIndex(tree2))
		rtest.Equals(t, map[string]restic.ID{"/2": tree2}, j.trees)
		rtest.Equals(t, []string{"a", "b"}, resumeNodeNames(j.takeFiles("/1")))
		rtest.Equals(t, 0, len(j.takeFiles("/2")))
		rtest.OK(t, j.Close())
		rtest.Equals(t, []string{
			resumeFilesRecord("/1", "a,b"),
			resumeDirRecord("/1", tree1),
			resumeDirRecord("/2", tree2),
		}, describeResumeRecords(t, readTestResumeRecords(t, dir, aead)))
	})
}

func TestResumeJournalHeldFilesStayBounded(t *testing.T) {
	// three of these files exceed the limit, two do not
	large := func(name string) *data.Node {
		node := testResumeNode(name, 1)
		node.Content = testResumeContent(resumeHeldMaxSize * 2 / 5 / len(restic.ID{}))
		return node
	}
	tree := testResumeTree("large")

	for _, test := range []struct {
		name string
		run  func(j *ResumeJournal)
		want []string
	}{
		{"many directories", func(j *ResumeJournal) {
			for i, wantHeld := range []int{1, 2, 0, 1} {
				dir := fmt.Sprintf("/%d", i)
				recordResumeFiles(j, dir, large("f"))
				j.dirDone(dir, tree)
				rtest.Equals(t, wantHeld, len(j.held), fmt.Sprintf("held records after %d directories", i+1))
			}
		}, []string{
			resumeDirRecord("/0", tree),
			resumeDirRecord("/1", tree),
			resumeDirRecord("/2", tree),
			resumeFilesRecord("/0", "f"),
			resumeDirRecord("/0", tree),
			resumeFilesRecord("/1", "f"),
			resumeDirRecord("/1", tree),
			resumeFilesRecord("/2", "f"),
			resumeDirRecord("/2", tree),
			resumeDirRecord("/3", tree),
		}},
		{"one directory", func(j *ResumeJournal) {
			recordResumeFiles(j, "/flat", large("f0"), large("f1"), large("f2"), large("f3"))
			j.dirDone("/flat", tree)
			rtest.Equals(t, 1, len(j.held), "held records")
		}, []string{
			resumeDirRecord("/flat", tree),
			resumeFilesRecord("/flat", "f0"),
			resumeDirRecord("/flat", tree),
			resumeFilesRecord("/flat", "f1"),
			resumeDirRecord("/flat", tree),
			resumeFilesRecord("/flat", "f2"),
			resumeDirRecord("/flat", tree),
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := rtest.TempDir(t)
			aead := testResumeAEAD(t, 1)
			j := openTestResumeJournal(t, dir, aead, newTestTreeIndex())
			test.run(j)
			rtest.Assert(t, j.heldSize > 0 && j.heldSize <= resumeHeldMaxSize, "%d bytes held", j.heldSize)
			rtest.OK(t, j.Close())
			rtest.Equals(t, test.want, describeResumeRecords(t, readTestResumeRecords(t, dir, aead)))
		})
	}
}
