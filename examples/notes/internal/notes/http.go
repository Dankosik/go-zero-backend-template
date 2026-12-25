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
	if !s.allowed() {
		web.Problem(w, http.StatusForbidden)
		return false
	}
	return web.Decode(w, r, s.Config.MaxBytes, req)
}

func (s *ServiceContext) read(display bool) http.HandlerFunc {
	if display {
		return s.readWith(true, func(ctx context.Context, id int64) (Note, error) {
			return s.Preview.Show(ctx, id, s.allowed)
		})
	}
	return s.readWith(false, s.Notes.Get)
}

func (s *ServiceContext) readWith(display bool, fetch func(context.Context, int64) (Note, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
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
		case display:
			web.JSON(w, http.StatusOK, struct {
				Title    string `json:"title"`
				Revision int64  `json:"revision"`
			}{Title: note.Title, Revision: note.Revision}, "")
		default:
			web.JSON(w, http.StatusOK, note, "")
		}
	}
}

func (s *ServiceContext) rename(w http.ResponseWriter, r *http.Request) {
	s.renameWith(s.Notes.Rename)(w, r)
}

func (s *ServiceContext) renameWith(apply func(context.Context, Edit) (EditResult, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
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
		switch {
		case errors.Is(err, ErrConflict):
			web.Problem(w, http.StatusConflict)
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
}
