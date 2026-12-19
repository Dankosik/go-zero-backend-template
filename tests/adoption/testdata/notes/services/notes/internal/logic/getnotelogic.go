package logic

import (
	"context"
	"errors"
	"net/http"

	"example.org/library/services/notes/internal/repository"
	"example.org/library/services/notes/internal/svc"
	"example.org/library/services/notes/internal/types"
)

type GetNoteLogic struct {
	ctx   context.Context
	notes repository.Notes
}

func NewGetNoteLogic(ctx context.Context, s *svc.ServiceContext) *GetNoteLogic {
	return &GetNoteLogic{ctx: ctx, notes: s.Notes}
}

func (l *GetNoteLogic) GetNote(req *types.GetNoteRequest) (*types.GetNoteResponse, error) {
	if req.ID <= 0 {
		return nil, failure(http.StatusBadRequest)
	}
	return noteResponse(l.notes.Get(l.ctx, req.ID))
}

func noteResponse(note repository.Note, err error) (*types.GetNoteResponse, error) {
	if errors.Is(err, repository.ErrNotFound) {
		return nil, failure(http.StatusNotFound)
	}
	if err != nil {
		return nil, failure(http.StatusServiceUnavailable)
	}
	return &types.GetNoteResponse{Title: note.Title, Revision: note.Revision}, nil
}
