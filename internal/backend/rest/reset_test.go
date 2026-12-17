package rest_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/restic/restic/internal/backend"
	"github.com/restic/restic/internal/backend/rest"
	rtest "github.com/restic/restic/internal/test"
	"golang.org/x/time/rate"
)

// TestSaveResetsConnectionWhenCancelled uploads to a server that limits how
// fast it reads. Whatever it can still read after the upload was cancelled is
// bandwidth that other uploads have to wait for.
func TestSaveResetsConnectionWhenCancelled(t *testing.T) {
	const bytesPerSecond = 1 << 20
	halfSecondRead := make(chan struct{})
	ended := make(chan int, 1)
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		limiter := rate.NewLimiter(bytesPerSecond, 64<<10)
		buf := make([]byte, 32<<10)
		total := 0
		for {
			n, err := r.Body.Read(buf)
			before := total
			total += n
			if before < bytesPerSecond/2 && total >= bytesPerSecond/2 {
				close(halfSecondRead)
			}
			if err != nil {
				ended <- total
				return
			}
			_ = limiter.WaitN(context.Background(), n)
		}
	}))
	defer server.Close()

	u, err := url.Parse(server.URL + "/")
	rtest.OK(t, err)
	rt, err := backend.Transport(backend.TransportOptions{})
	rtest.OK(t, err)
	be, err := rest.Open(t.Context(), rest.Config{URL: u, Connections: 1}, rt, t.Logf)
	rtest.OK(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		<-halfSecondRead
		cancel()
	}()
	h := backend.Handle{Type: backend.PackFile, Name: "0123456789abcdef"}
	err = be.Save(ctx, h, backend.NewByteReader(rtest.Random(1, 16<<20), nil))
	rtest.Assert(t, errors.Is(err, context.Canceled), "unexpected error %v", err)

	cancelled := time.Now()
	total := <-ended
	took := time.Since(cancelled)
	t.Logf("the server read %d KiB, and until %v after the upload was cancelled", total>>10, took)
	rtest.Assert(t, took < time.Second, "the server kept reading a cancelled upload for %v", took)
}
