package main

import (
	"context"
	"errors"
	"math"
	"net/http"
	"strings"
	"unicode/utf8"

	"example.com/backend/internal/platform/web"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/zeromicro/go-zero/rest/httpx"
)

func decodeNote[T any](w http.ResponseWriter, r *http.Request, maxBytes int64, req *T) bool {
	if !Allowed() {
		web.Problem(w, http.StatusForbidden)
		return false
	}
	return web.Decode(w, r, maxBytes, req)
}

func (s *ServiceContext) read(display bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID int64 `json:"id"`
		}
		if !decodeNote(w, r, s.Config.MaxBytes, &req) {
			return
		}
		if req.ID <= 0 {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		var note Note
		var err error
		if display {
			note, err = s.Preview.Show(r.Context(), req.ID, Allowed)
		} else {
			note, err = s.Notes.Get(r.Context(), req.ID)
		}
		switch {
		case errors.Is(err, ErrPermission):
			web.Problem(w, http.StatusForbidden)
		case errors.Is(err, ErrNotFound):
			web.Problem(w, http.StatusNotFound)
		case err != nil:
			web.Problem(w, http.StatusServiceUnavailable)
		case display:
			httpx.OkJsonCtx(r.Context(), w, struct {
				Title    string `json:"title"`
				Revision int64  `json:"revision"`
			}{note.Title, note.Revision})
		default:
			httpx.OkJsonCtx(r.Context(), w, note)
		}
	}
}

func (s *ServiceContext) rename(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID       int64  `json:"id"`
		Expected int64  `json:"expected"`
		Title    string `json:"title"`
		Op       string `json:"op"`
	}
	if !decodeNote(w, r, s.Config.MaxBytes, &req) {
		return
	}
	var op pgtype.UUID
	if req.ID < 1 || req.Expected < 1 || req.Expected == math.MaxInt64 ||
		len(req.Title) == 0 || len(req.Title) > 512 || !utf8.ValidString(req.Title) || strings.ContainsRune(req.Title, 0) ||
		op.Scan(req.Op) != nil || op.String() != req.Op || op.Bytes == [16]byte{} {
		web.Problem(w, http.StatusBadRequest)
		return
	}
	result, err := s.Notes.Rename(r.Context(), Edit{
		Actor: s.Actor, ID: req.ID, Expected: req.Expected, Op: op.Bytes, Title: req.Title,
	})
	switch {
	case errors.Is(err, ErrConflict):
		web.Problem(w, http.StatusConflict)
	case errors.Is(err, ErrUnavailable):
		web.Problem(w, http.StatusServiceUnavailable)
	case errors.Is(err, context.DeadlineExceeded):
		web.Problem(w, http.StatusGatewayTimeout)
	case errors.Is(err, ErrOutcomeUnknown):
		web.OutcomeUnknown(w)
	case err != nil:
		web.Problem(w, http.StatusInternalServerError)
	default:
		if s.Preview != nil {
			s.Preview.Invalidate(r.Context(), req.ID, result)
		}
		httpx.OkJsonCtx(r.Context(), w, struct {
			Revision int64 `json:"revision"`
		}{result.Revision})
	}
}
