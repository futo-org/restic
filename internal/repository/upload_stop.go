package repository

import (
	"context"
	"fmt"
	"io"

	"github.com/restic/restic/internal/backend"
	"github.com/restic/restic/internal/debug"
	"github.com/restic/restic/internal/errors"
	"github.com/restic/restic/internal/restic"
)

// errUploadAbandoned wraps restic.ErrStopped and not context.Canceled, because
// a backend can also fail with the latter while nobody stopped it.
var errUploadAbandoned = fmt.Errorf("upload abandoned: %w", restic.ErrStopped)

// AbandonUploads drops every pack that is not stored yet, while the index of
// the stored ones is still saved. From then on WithBlobUploader never succeeds
// but returns an error wrapping restic.ErrStopped, so that no snapshot can
// reference the dropped packs.
func (r *Repository) AbandonUploads() {
	r.abandon()
}

// checkAbandoned returns an error once packs have to be dropped. A cancelled
// ctx takes precedence, as it must not pass for a stop that keeps the index.
func (r *Repository) checkAbandoned(ctx context.Context) error {
	if r.abandoned.Err() == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return errUploadAbandoned
}

func (r *Repository) uploadPack(ctx context.Context, h backend.Handle, rd *backend.FileReader) error {
	uploadCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(r.abandoned, cancel)()

	// wrapped inside of rd, which has to stay seekable: the B2 backend keeps
	// the whole pack in memory otherwise
	rd.ReadSeeker = &cancelableReader{ReadSeeker: rd.ReadSeeker, ctx: uploadCtx}
	err := r.be.Save(uploadCtx, h, rd)
	if err == nil {
		return nil
	}
	debug.Log("Save(%v) error: %v", h, err)
	if abandoned := r.checkAbandoned(ctx); abandoned != nil && errors.Is(err, context.Canceled) {
		return abandoned
	}
	return err
}

// cancelableReader ends the upload to a backend that ignores its context.
type cancelableReader struct {
	io.ReadSeeker
	ctx context.Context
}

func (r *cancelableReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.ReadSeeker.Read(p)
}
