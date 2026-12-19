package handler

import (
	"errors"
	"net/http"
	"os"

	"example.org/library/internal/platform/web"
	"example.org/library/services/notes/internal/repository"

	"github.com/zeromicro/go-zero/rest/httpx"
)

func decodeNote[T any](w http.ResponseWriter, r *http.Request, maxBytes int64, req *T) bool {
	return allowNote(w) && web.Decode(w, r, maxBytes, req)
}

func allowNote(w http.ResponseWriter) bool {
	access, err := os.ReadFile("/run/notes/access")
	if err != nil || string(access) != "allow" {
		web.Problem(w, http.StatusForbidden)
		return false
	}
	return true
}

func writeNote(w http.ResponseWriter, r *http.Request, resp any, err error) {
	if err == nil {
		httpx.OkJsonCtx(r.Context(), w, resp)
		return
	}
	if errors.Is(err, repository.ErrOutcomeUnknown) {
		web.OutcomeUnknown(w)
		return
	}
	if problem, ok := err.(interface{ HTTPStatus() int }); ok {
		web.Problem(w, problem.HTTPStatus())
		return
	}
	web.Problem(w, http.StatusInternalServerError)
}
