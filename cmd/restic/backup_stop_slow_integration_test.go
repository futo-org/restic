package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/restic/restic/internal/backend/retry"
	"github.com/restic/restic/internal/data"
	"github.com/restic/restic/internal/errors"
	"github.com/restic/restic/internal/fs"
	"github.com/restic/restic/internal/global"
	"github.com/restic/restic/internal/restic"
	rtest "github.com/restic/restic/internal/test"
	"golang.org/x/time/rate"
)

type stopTestUpload int

const (
	uploadNormally stopTestUpload = iota
	uploadFails
	uploadTrickles
	uploadUnanswered
)

// stopTestServer is a REST server whose uploads share one paced link, like
// those of a proxy that limits the upload rate. The hooks run with mu held.
type stopTestServer struct {
	*httptest.Server
	uplink *rate.Limiter

	mu       sync.Mutex
	files    map[string][]byte
	started  int
	finished int
	onUpload func(name string, size int64) stopTestUpload
	onStored func(name string)
	hangs    func(method, name string) bool
}

func newStopTestServer(t *testing.T) *stopTestServer {
	s := &stopTestServer{
		uplink: rate.NewLimiter(rate.Inf, 64<<10),
		files:  make(map[string][]byte),
	}
	s.Server = httptest.NewServer(s)
	t.Cleanup(s.Close)
	return s
}

func (s *stopTestServer) behaveNormally() {
	s.uplink.SetLimit(rate.Inf)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onUpload, s.onStored, s.hangs = nil, nil, nil
}

func (s *stopTestServer) unfinished() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.started - s.finished
}

func (s *stopTestServer) list(dir string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var names []string
	for name := range s.files {
		if path.Dir(name) == dir {
			names = append(names, path.Base(name))
		}
	}
	return names
}

func (s *stopTestServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Path
	s.mu.Lock()
	hang := s.hangs != nil && s.hangs(r.Method, name)
	content, exists := s.files[name]
	s.mu.Unlock()

	switch {
	case hang:
		// the server only notices that the client is gone after it read the body
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	case r.Method == http.MethodPost && name == "/":
	case r.Method == http.MethodPost:
		s.store(w, r, name)
	case r.Method == http.MethodDelete:
		s.mu.Lock()
		delete(s.files, name)
		s.mu.Unlock()
	case strings.HasSuffix(name, "/"):
		s.serveList(w, path.Clean(name))
	case exists:
		http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(content))
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (s *stopTestServer) serveList(w http.ResponseWriter, dir string) {
	type entry struct {
		Name string `json:"name"`
		Size int    `json:"size"`
	}
	entries := []entry{}
	for _, name := range s.list(dir) {
		s.mu.Lock()
		entries = append(entries, entry{Name: name, Size: len(s.files[path.Join(dir, name)])})
		s.mu.Unlock()
	}
	w.Header().Set("Content-Type", "application/vnd.x.restic.rest.v2")
	_ = json.NewEncoder(w).Encode(entries)
}

func (s *stopTestServer) store(w http.ResponseWriter, r *http.Request, name string) {
	upload := uploadNormally
	s.mu.Lock()
	s.started++
	if s.onUpload != nil {
		upload = s.onUpload(name, r.ContentLength)
	}
	s.mu.Unlock()
	if upload == uploadFails {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	content, err := s.receive(r, upload)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.finished++
	s.files[name] = content
	if s.onStored != nil {
		s.onStored(name)
	}
	s.mu.Unlock()
	if upload == uploadUnanswered {
		<-r.Context().Done()
	}
}

func (s *stopTestServer) receive(r *http.Request, upload stopTestUpload) ([]byte, error) {
	content := make([]byte, 0, r.ContentLength)
	buf := make([]byte, 32<<10)
	if upload == uploadTrickles {
		buf = buf[:1<<10]
	}
	for {
		n, err := r.Body.Read(buf)
		content = append(content, buf[:n]...)
		if err == io.EOF {
			return content, nil
		}
		if err != nil {
			return nil, err
		}
		if upload == uploadTrickles {
			time.Sleep(10 * time.Millisecond)
		} else if err := s.uplink.WaitN(context.Background(), n); err != nil {
			return nil, err
		}
	}
}

const (
	stopTestFileSize = 32 << 10
	// stopTestFullPack is less than any pack that was uploaded because it was
	// full, and more than the tree packs and the index of these backups.
	stopTestFullPack = 3 << 20
)

type stopTest struct {
	env    *testEnvironment
	server *stopTestServer
	gopts  global.Options
	opts   BackupOptions
	blobs  []restic.ID
}

// newStopTest creates files that are one blob each and a repository with the
// smallest pack size, whose uploads use up to four connections.
func newStopTest(t *testing.T, dirs, files int) *stopTest {
	env, cleanup := withTestEnvironment(t)
	t.Cleanup(cleanup)

	s := &stopTest{
		env:    env,
		server: newStopTestServer(t),
		gopts:  resumeTestGopts(env.gopts, true, 2),
		opts:   BackupOptions{Host: resumeTestHost, GroupBy: data.SnapshotGroupByOptions{Host: true, Path: true}},
	}
	for d := range dirs {
		dir := filepath.Join(env.testdata, fmt.Sprintf("d%02d", d))
		rtest.OK(t, os.MkdirAll(dir, 0700))
		for f := range files {
			content := rtest.Random(d*files+f, stopTestFileSize)
			rtest.OK(t, os.WriteFile(filepath.Join(dir, fmt.Sprintf("f%02d", f)), content, 0600))
			s.blobs = append(s.blobs, restic.Hash(content))
		}
	}

	s.gopts.Repo = "rest:" + s.server.URL + "/"
	s.gopts.PackSize = 4
	s.gopts.Extended["rest.connections"] = "4"
	s.gopts.BackendTestHook = nil
	rtest.OK(t, withTermStatus(t, s.gopts, func(ctx context.Context, gopts global.Options) error {
		return runInit(ctx, InitOptions{}, gopts, nil, gopts.Term)
	}))
	return s
}

type stoppedBackup struct {
	err    error
	took   time.Duration
	output resumeTestOutput
	stderr string
}

// stop runs a backup. arrange sets the hooks of the server, one of which has to
// stop the backup by calling closeStdin. They are removed again afterwards.
func (s *stopTest) stop(t *testing.T, timeout time.Duration, arrange func(closeStdin func())) stoppedBackup {
	t.Helper()
	stdin, parent := io.Pipe()
	requested := make(chan time.Time, 1)
	var once sync.Once
	s.server.mu.Lock()
	arrange(func() {
		once.Do(func() {
			requested <- time.Now()
			_ = parent.Close()
		})
	})
	s.server.mu.Unlock()

	opts := s.opts
	opts.StopOnStdinClose = true
	opts.StopTimeout = timeout
	var stdout, stderr bytes.Buffer
	err := withTermStatusRaw(stdin, &stdout, &stderr, s.gopts, func(ctx context.Context, gopts global.Options) error {
		return runBackup(ctx, opts, gopts, gopts.Term, []string{s.env.testdata})
	})
	if len(requested) == 0 {
		t.Fatalf("the backup ended before it was stopped: %v", err)
	}
	took := time.Since(<-requested)
	t.Logf("backup ended %v after the stop: %v", took, err)

	s.server.behaveNormally()
	return stoppedBackup{err: err, took: took, output: parseResumeTestOutput(t, stdout.String()), stderr: stderr.String()}
}

const (
	stopTestSaved    = "backup stopped before completion"
	stopTestTimedOut = "backup stopped before completion: --stop-timeout ran out before its progress was saved"
)

// checkStopped checks what holds after every stop that did not finish the
// backup: it ended in time, without a lock or a snapshot, and the repository
// is intact.
func (s *stopTest) checkStopped(t *testing.T, stopped stoppedBackup, timeout time.Duration, message string) {
	t.Helper()
	rtest.Assert(t, errors.Is(stopped.err, restic.ErrStopped), "unexpected error %v", stopped.err)
	rtest.Equals(t, message, stopped.err.Error())
	rtest.Assert(t, stopped.took < timeout, "the stop took %v of %v", stopped.took, timeout)
	rtest.Assert(t, stopped.output.summary == nil, "the stopped backup printed a summary")
	rtest.Equals(t, 0, len(s.server.list("/locks")), "locks")
	rtest.Equals(t, 0, len(s.server.list("/snapshots")), "snapshots")
	s.check(t)
}

// check tolerates unused blobs, which a stopped backup leaves by design.
func (s *stopTest) check(t *testing.T) {
	t.Helper()
	gopts := s.gopts
	gopts.JSON = false
	stdout, stderr, err := testRunCheckOutput(t, gopts, false)
	rtest.Assert(t, err == nil, "check failed: %v\n%v\n%v", err, stdout, stderr)
}

func (s *stopTest) storedFiles(t *testing.T) int {
	t.Helper()
	indexed := testListBlobs(t, s.gopts)
	stored := 0
	for _, id := range s.blobs {
		if indexed.Has(id) {
			stored++
		}
	}
	return stored
}

// resume runs the next backup and returns how many files it did not read.
func (s *stopTest) resume(t *testing.T) int {
	t.Helper()
	stdout, _, err := withCaptureStdoutStderr(t, s.gopts, func(ctx context.Context, gopts global.Options) error {
		return runBackup(ctx, s.opts, gopts, gopts.Term, []string{s.env.testdata})
	})
	rtest.OK(t, err)
	s.check(t)

	summary := parseResumeTestOutput(t, stdout.String()).summary
	rtest.Assert(t, summary != nil, "missing summary")
	rtest.Equals(t, uint(len(s.blobs)), summary.FilesNew, "files in the snapshot")
	if summary.FilesResumed == nil {
		return 0
	}
	return int(*summary.FilesResumed)
}

func TestBackupStopOnSlowLink(t *testing.T) {
	const timeout = 4500 * time.Millisecond
	s := newStopTest(t, 64, 32)
	s.server.uplink.SetLimit(16 << 20)

	stopped := s.stop(t, timeout, func(closeStdin func()) {
		packs := 0
		s.server.onStored = func(name string) {
			if path.Dir(name) == "/data" {
				packs++
			}
			if packs == 5 {
				// too slow for the uploads that are running now
				s.server.uplink.SetLimit(1 << 20)
				closeStdin()
			}
		}
	})
	rtest.Assert(t, s.server.unfinished() > 0, "no upload was abandoned")
	s.checkStopped(t, stopped, timeout, stopTestSaved)
	rtest.Equals(t, "", stopped.stderr, "messages about abandoned uploads")

	stored := s.storedFiles(t)
	resumed := s.resume(t)
	t.Logf("%d files, %d stored, %d resumed", len(s.blobs), stored, resumed)
	rtest.Assert(t, stored > 0 && stored < len(s.blobs), "%d of %d files stored", stored, len(s.blobs))
	rtest.Assert(t, resumed <= stored && resumed >= stored*9/10, "resumed %d of %d stored files", resumed, stored)
}

func TestBackupStopOnFailingBackend(t *testing.T) {
	const timeout = 6 * time.Second
	s := newStopTest(t, 16, 32)
	retry.TestNormalRetries(t)

	stopped := s.stop(t, timeout, func(closeStdin func()) {
		s.server.onStored = func(name string) {
			if path.Dir(name) == "/data" {
				s.server.onUpload = func(string, int64) stopTestUpload { return uploadFails }
				closeStdin()
			}
		}
	})
	s.checkStopped(t, stopped, timeout, stopTestTimedOut)
	rtest.Assert(t, errors.Is(stopped.err, errStopTimedOut), "unexpected error %v", stopped.err)
	rtest.Equals(t, 0, len(s.server.list("/index")), "index files")

	rtest.Equals(t, 0, s.resume(t), "resumed files without an index")
}

func TestBackupStopDuringFinalFlush(t *testing.T) {
	const timeout = 3 * time.Second
	s := newStopTest(t, 8, 64)

	stopped := s.stop(t, timeout, func(closeStdin func()) {
		fullPacks, treeStored := 0, false
		s.server.onUpload = func(_ string, size int64) stopTestUpload {
			if size < stopTestFullPack {
				return uploadNormally
			}
			fullPacks++
			if fullPacks > 2 {
				return uploadTrickles
			}
			return uploadNormally
		}
		s.server.onStored = func(name string) {
			if path.Dir(name) != "/data" {
				return
			}
			stored := 0
			for other, content := range s.server.files {
				if path.Dir(other) == "/data" && len(content) >= stopTestFullPack {
					stored++
				}
			}
			treeStored = treeStored || len(s.server.files[name]) < stopTestFullPack
			if treeStored && stored == 2 {
				closeStdin()
			}
		}
	})
	rtest.Assert(t, s.server.unfinished() > 0, "no upload was abandoned")
	s.checkStopped(t, stopped, timeout, stopTestSaved)

	stored := s.storedFiles(t)
	t.Logf("%d of %d files stored", stored, len(s.blobs))
	rtest.Assert(t, stored > 0 && stored < len(s.blobs), "%d of %d files stored", stored, len(s.blobs))
	rtest.Equals(t, stored, s.resume(t), "resumed files")
}

func TestBackupStopWhileSnapshotIsSaved(t *testing.T) {
	const timeout = 6 * time.Second
	for _, complete := range []bool{true, false} {
		s := newStopTest(t, 1, 1)
		t.Run(fmt.Sprintf("complete %v", complete), func(t *testing.T) {
			t.Parallel()
			stopped := s.stop(t, timeout, func(closeStdin func()) {
				s.server.onUpload = func(name string, _ int64) stopTestUpload {
					if path.Dir(name) != "/snapshots" {
						return uploadNormally
					}
					closeStdin()
					return uploadUnanswered
				}
				s.server.onStored = func(name string) {
					if path.Dir(name) != "/snapshots" {
						return
					}
					if !complete {
						s.server.files[name] = s.server.files[name][:100]
					}
					s.server.hangs = func(_, name string) bool { return name == "/snapshots/" }
				}
			})
			rtest.Assert(t, stopped.took < timeout, "the stop took %v of %v", stopped.took, timeout)
			rtest.Equals(t, 0, len(s.server.list("/locks")), "locks")

			if !complete {
				rtest.Assert(t, errors.Is(stopped.err, errStopTimedOut), "unexpected error %v", stopped.err)
				rtest.Assert(t, stopped.output.summary == nil, "the stopped backup printed a summary")
				return
			}
			rtest.OK(t, stopped.err)
			rtest.Assert(t, stopped.output.summary != nil, "missing summary")
			rtest.Equals(t, []string{stopped.output.summary.SnapshotID}, s.server.list("/snapshots"))
			s.check(t)
		})
	}
}

func TestBackupStopOnHealthyBackendIsUnchanged(t *testing.T) {
	const timeout = 15 * time.Second
	s := newStopTest(t, 4, 8)

	var closeStdin func()
	testFS := newResumeTestFS(func(name string) error {
		switch filepath.Base(filepath.Dir(name)) {
		case "d02":
			closeStdin()
		case "d03":
			// nothing tells when the stop reached the archiver, which must not
			// finish all files before that
			time.Sleep(500 * time.Millisecond)
		}
		return nil
	})
	backupFSTestHook = func(base fs.FS) fs.FS {
		testFS.FS = base
		return testFS
	}
	defer func() { backupFSTestHook = nil }()
	stopped := s.stop(t, timeout, func(stop func()) { closeStdin = stop })
	backupFSTestHook = nil

	rtest.Equals(t, 0, s.server.unfinished(), "abandoned uploads")
	s.checkStopped(t, stopped, timeout, stopTestSaved)
	rtest.Equals(t, "", stopped.stderr, "messages while stopping")

	finished := 0
	for item, action := range stopped.output.actions {
		if action == "new" && !strings.HasSuffix(item, "/") {
			finished++
		}
	}
	rtest.Assert(t, finished > 0 && finished < len(s.blobs), "%d of %d files finished before the stop", finished, len(s.blobs))
	stored := s.storedFiles(t)
	rtest.Assert(t, finished <= stored, "%d files finished, but only %d stored", finished, stored)
	rtest.Equals(t, finished, s.resume(t), "resumed files")
}

func TestBackupStopWhileRepositoryHangs(t *testing.T) {
	const timeout = 6 * time.Second
	for _, test := range []struct {
		name, method, prefix string
	}{
		{"opening the repository", http.MethodHead, "/config"},
		{"listing the keys", http.MethodGet, "/keys/"},
		{"creating the lock", http.MethodPost, "/locks/"},
		{"looking for the parent snapshot", http.MethodGet, "/snapshots/"},
		{"loading the index", http.MethodGet, "/index/"},
		{"saving the snapshot", http.MethodPost, "/snapshots/"},
	} {
		s := newStopTest(t, 1, 1)
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			stopped := s.stop(t, timeout, func(closeStdin func()) {
				s.server.hangs = func(method, name string) bool {
					if method != test.method || !strings.HasPrefix(name, test.prefix) {
						return false
					}
					closeStdin()
					return true
				}
			})
			s.checkStopped(t, stopped, timeout, stopTestTimedOut)
		})
	}
}

func TestBackupStopCancelled(t *testing.T) {
	s := newStopTest(t, 8, 64)
	stdin, parent := io.Pipe()
	var stdout, stderr bytes.Buffer
	opts := s.opts
	opts.StopOnStdinClose = true
	opts.StopTimeout = time.Hour

	err := withTermStatusRaw(stdin, &stdout, &stderr, s.gopts, func(ctx context.Context, gopts global.Options) error {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		s.server.mu.Lock()
		s.server.onUpload = func(name string, _ int64) stopTestUpload {
			if path.Dir(name) != "/data" {
				return uploadNormally
			}
			_ = parent.Close()
			cancel()
			return uploadTrickles
		}
		s.server.mu.Unlock()
		return runBackup(ctx, opts, gopts, gopts.Term, []string{s.env.testdata})
	})
	s.server.behaveNormally()

	rtest.Assert(t, errors.Is(err, context.Canceled) && !errors.Is(err, restic.ErrStopped), "unexpected error %v", err)
	rtest.Equals(t, 0, len(s.server.list("/index")), "index files")
	rtest.Equals(t, 0, len(s.server.list("/locks")), "locks")
	s.check(t)
}

const (
	stopTestArgs = "RESTIC_TEST_STOP_ARGS"
	stopTestExit = `{"message_type":"exit_error","code":130,"message":"backup stopped before completion, exiting because --stop-timeout ran out"}` + "\n"
)

// TestBackupStopProcess is not a test: stopProcess runs it in another process,
// as it ends like restic does.
func TestBackupStopProcess(t *testing.T) {
	args := os.Getenv(stopTestArgs)
	if args == "" {
		t.Skip("only runs in another process")
	}
	os.Args = append([]string{"restic"}, strings.Split(args, "\n")...)
	main()
}

// runProcess runs a backup in another process and returns its exit code and how
// long it took to end once arrange stopped it by signal or, for nil, stdin EOF.
func (s *stopTest) runProcess(t *testing.T, stdout, stderr io.Writer, timeout time.Duration, sig os.Signal, arrange func(stop func())) (time.Duration, int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestBackupStopProcess$")
	flag := "--stop-on-stdin-close"
	if sig != nil {
		flag = "--graceful-stop"
	}
	cmd.Env = append(os.Environ(), "RESTIC_PASSWORD="+rtest.TestPassword, stopTestArgs+"="+strings.Join([]string{
		"backup", "--json", "--repo", s.gopts.Repo, "--cache-dir", s.env.cache, "--pack-size", "4",
		flag, "--stop-timeout", timeout.String(), s.env.testdata,
	}, "\n"))
	cmd.Stdout, cmd.Stderr = stdout, stderr
	stdin, err := cmd.StdinPipe()
	rtest.OK(t, err)

	var once sync.Once
	stopped := make(chan time.Time, 1)
	s.server.mu.Lock()
	arrange(func() {
		once.Do(func() {
			stopped <- time.Now()
			if sig != nil {
				if err := cmd.Process.Signal(sig); err != nil {
					t.Errorf("sending %v: %v", sig, err)
				}
			} else {
				_ = stdin.Close()
			}
		})
	})
	// Publish cmd.Process before a server hook can signal it.
	err = cmd.Start()
	s.server.mu.Unlock()
	rtest.OK(t, err)
	err = cmd.Wait()
	ended := time.Now()
	s.server.behaveNormally()
	if len(stopped) == 0 {
		t.Fatalf("the process ended before it was stopped: %v", err)
	}
	took := ended.Sub(<-stopped)
	t.Logf("exited %v after the stop: %v", took, err)
	return took, cmd.ProcessState.ExitCode()
}

// stopProcess runs a backup in another process and stops it once a pack is
// stored. From then on the server answers nothing if it hangs, else it stores
// everything but further full packs.
func (s *stopTest) stopProcess(t *testing.T, stderr io.Writer, timeout time.Duration, hangs bool) time.Duration {
	t.Helper()
	took, code := s.runProcess(t, nil, stderr, timeout, nil, func(closeStdin func()) {
		s.server.onStored = func(name string) {
			if path.Dir(name) != "/data" {
				return
			}
			s.server.hangs = func(string, string) bool { return hangs }
			s.server.onUpload = func(_ string, size int64) stopTestUpload {
				if size < stopTestFullPack {
					return uploadNormally
				}
				return uploadTrickles
			}
			closeStdin()
		}
	})
	rtest.Equals(t, 130, code)
	return took
}

func TestBackupStopExitsWhileCleanupHangs(t *testing.T) {
	const timeout = 1500 * time.Millisecond
	s := newStopTest(t, 8, 64)
	var stderr bytes.Buffer
	took := s.stopProcess(t, &stderr, timeout, true)
	// removing the lock alone would take a minute
	rtest.Assert(t, took >= timeout && took < timeout+20*time.Second, "exited after %v", took)

	lines := slices.Collect(strings.Lines(stderr.String()))
	rtest.Assert(t, len(lines) > 0, "no message on stderr")
	rtest.Equals(t, stopTestExit, lines[len(lines)-1])
	rtest.Equals(t, 1, strings.Count(stderr.String(), "exit_error"))

	rtest.Equals(t, 1, len(s.server.list("/locks")), "locks nothing could remove")
	rtest.OK(t, withTermStatus(t, s.gopts, func(ctx context.Context, gopts global.Options) error {
		return runUnlock(ctx, UnlockOptions{}, gopts, gopts.Term)
	}))
	rtest.Equals(t, 0, len(s.server.list("/locks")), "stale locks")
	s.check(t)
}
