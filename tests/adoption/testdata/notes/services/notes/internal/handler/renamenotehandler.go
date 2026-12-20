package handler

import (
	"errors"
	"net/http"

	"example.org/library/internal/platform/web"
	"example.org/library/services/notes/internal/logic"
	"example.org/library/services/notes/internal/repository"
	"example.org/library/services/notes/internal/svc"
	"example.org/library/services/notes/internal/types"
)

func RenameNoteHandler(s *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req types.RenameNoteRequest
		if !decodeNote(w, r, s.Config.MaxBytes, &req) {
			return
		}
		resp, err := logic.NewRenameNoteLogic(r.Context(), s).RenameNote(&req)
		if errors.Is(err, repository.ErrOutcomeUnknown) {
			web.OutcomeUnknown(w)
			return
		}
		writeNote(w, r, resp, err)
	}
}
