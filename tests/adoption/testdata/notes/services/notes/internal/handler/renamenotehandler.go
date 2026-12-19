package handler

import (
	"net/http"

	"example.org/library/services/notes/internal/logic"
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
		writeNote(w, r, resp, err)
	}
}
