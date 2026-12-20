package logic

import (
	"context"
	"net/http"

	"example.org/library/services/notes/internal/repository"
	"example.org/library/services/notes/internal/svc"
	"example.org/library/services/notes/internal/types"
)

type DisplayNoteLogic struct {
	ctx     context.Context
	preview *repository.Preview
}

func NewDisplayNoteLogic(ctx context.Context, s *svc.ServiceContext) *DisplayNoteLogic {
	return &DisplayNoteLogic{ctx: ctx, preview: s.Preview}
}

func (l *DisplayNoteLogic) DisplayNote(req *types.GetNoteRequest) (*types.GetNoteResponse, error) {
	if req.ID <= 0 {
		return nil, failure(http.StatusBadRequest)
	}
	note, err := l.preview.Show(l.ctx, req.ID, svc.Allowed)
	if err == repository.ErrPermission {
		return nil, failure(http.StatusForbidden)
	}
	return noteResponse(note, err)
}
