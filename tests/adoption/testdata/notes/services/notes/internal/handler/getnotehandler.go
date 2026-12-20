package handler

import (
	"net/http"

	"example.org/library/services/notes/internal/logic"
	"example.org/library/services/notes/internal/svc"
	"example.org/library/services/notes/internal/types"
)

func GetNoteHandler(s *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req types.GetNoteRequest
		if !decodeNote(w, r, s.Config.MaxBytes, &req) {
			return
		}
		resp, err := logic.NewGetNoteLogic(r.Context(), s).GetNote(&req)
		writeNote(w, r, resp, err)
	}
}
