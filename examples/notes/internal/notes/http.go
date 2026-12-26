package notes

import (
	"context"
	"errors"
	"math"
	"net/http"
	"strings"
	"unicode/utf8"

	"example.com/backend/internal/platform/runtime/strict"
	"example.com/backend/internal/platform/web"
)

const maxTitleBytes = 512

func validTitle(s string) bool {
	return s != "" && len(s) <= maxTitleBytes && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

func decodeNote[T any](s *ServiceContext, w http.ResponseWriter, r *http.Request, req *T) bool {
	if s == nil || s.allowed == nil || !s.allowed() {
		web.Problem(w, http.StatusForbidden)
		return false
	}
	return web.Decode(w, r, s.Config.MaxBytes, req)
}

func writeNote(w http.ResponseWriter, note Note) {
	web.JSON(w, http.StatusOK, note, "")
}

func writeDisplayNote(w http.ResponseWriter, note Note) {
	web.JSON(w, http.StatusOK, struct {
		Title    string `json:"title"`
		Revision int64  `json:"revision"`
	}{Title: note.Title, Revision: note.Revision}, "")
}

func (s *ServiceContext) get(w http.ResponseWriter, r *http.Request) {
	s.serveRead(w, r, s.fetchNote, writeNote)
}

func (s *ServiceContext) fetchNote(ctx context.Context, id int64) (Note, error) {
	return s.Notes.Get(ctx, id)
}

func (s *ServiceContext) display(w http.ResponseWriter, r *http.Request) {
	s.serveRead(w, r, s.showDisplay, writeDisplayNote)
}

func (s *ServiceContext) showDisplay(ctx context.Context, id int64) (Note, error) {
	return s.Preview.Show(ctx, id, s.allowed)
}

func (s *ServiceContext) serveRead(
	w http.ResponseWriter,
	r *http.Request,
	fetch func(context.Context, int64) (Note, error),
	respond func(http.ResponseWriter, Note),
) {
	var req struct {
		ID int64 `json:"id"`
	}
	if !decodeNote(s, w, r, &req) {
		return
	}
	if req.ID <= 0 {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	note, err := fetch(r.Context(), req.ID)
	switch {
	case errors.Is(err, ErrPermission):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, ErrNotFound):
		web.Problem(w, http.StatusNotFound)
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, ErrTimeout):
		web.Problem(w, http.StatusGatewayTimeout)
	case errors.Is(err, ErrUnavailable):
		web.Problem(w, http.StatusServiceUnavailable)
	case err != nil:
		web.Error(w, err)
	default:
		respond(w, note)
	}
}

func (s *ServiceContext) rename(w http.ResponseWriter, r *http.Request) {
	s.serveRename(w, r, s.applyRename)
}

func (s *ServiceContext) applyRename(ctx context.Context, edit Edit) (EditResult, error) {
	return s.Notes.Rename(ctx, edit)
}

func (s *ServiceContext) serveRename(
	w http.ResponseWriter,
	r *http.Request,
	apply func(context.Context, Edit) (EditResult, error),
) {
	var req struct {
		ID       int64  `json:"id"`
		Expected int64  `json:"expected"`
		Title    string `json:"title"`
		Op       string `json:"op"`
	}
	if !decodeNote(s, w, r, &req) {
		return
	}
	op, ok := strict.ParseUUID(req.Op)
	if req.ID < 1 || req.Expected < 1 || req.Expected == math.MaxInt64 || !validTitle(req.Title) || !ok {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	result, err := apply(r.Context(), Edit{
		Actor: s.Actor, ID: req.ID, Expected: req.Expected, Op: op, Title: req.Title,
	})
	// A replay can wait for the original transaction while access changes.
	replay := err == nil && !result.Changed
	mismatch := errors.Is(err, ErrPayloadMismatch)
	switch {
	case (replay || mismatch) && !s.allowed():
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, ErrVersionConflict):
		web.VersionConflict(w)
	case mismatch:
		web.PayloadMismatch(w)
	case errors.Is(err, ErrUnavailable):
		web.Problem(w, http.StatusServiceUnavailable)
	case errors.Is(err, ErrOutcomeUnknown):
		web.OutcomeUnknown(w)
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, ErrTimeout):
		web.Problem(w, http.StatusGatewayTimeout)
	case err != nil:
		web.Error(w, err)
	default:
		if s.Preview != nil {
			s.Preview.Invalidate(r.Context(), req.ID, result)
		}
		web.JSON(w, http.StatusOK, struct {
			Revision int64 `json:"revision"`
		}{Revision: result.Revision}, "")
	}
}
