package handler

import (
	"net/http"

	"example.org/library/services/notes/internal/logic"
	"example.org/library/services/notes/internal/svc"
	"example.org/library/services/notes/internal/types"
)

func DisplayNoteHandler(s *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req types.GetNoteRequest
		if !decodeNote(w, r, s.Config.MaxBytes, &req) {
			return
		}
		resp, err := logic.NewDisplayNoteLogic(r.Context(), s).DisplayNote(&req)
		if !allowNote(w) {
			return
		}
		writeNote(w, r, resp, err)
	}
}
