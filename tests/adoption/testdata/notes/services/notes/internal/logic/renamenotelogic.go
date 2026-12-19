package logic

import (
	"context"
	"errors"
	"math"
	"net/http"
	"strings"
	"unicode/utf8"

	"example.org/library/services/notes/internal/repository"
	"example.org/library/services/notes/internal/svc"
	"example.org/library/services/notes/internal/types"

	"github.com/jackc/pgx/v5/pgtype"
)

type RenameNoteLogic struct {
	ctx   context.Context
	notes repository.Notes
	actor int64
}

func NewRenameNoteLogic(ctx context.Context, s *svc.ServiceContext) *RenameNoteLogic {
	return &RenameNoteLogic{ctx: ctx, notes: s.Notes, actor: s.Actor}
}

func (l *RenameNoteLogic) RenameNote(req *types.RenameNoteRequest) (*types.RenameNoteResponse, error) {
	if req.ID == nil || *req.ID < 1 || req.Expected == nil || *req.Expected < 1 || *req.Expected == math.MaxInt64 ||
		req.Title == nil || len(*req.Title) == 0 || len(*req.Title) > 512 || !utf8.ValidString(*req.Title) || strings.ContainsRune(*req.Title, 0) {
		return nil, failure(http.StatusBadRequest)
	}
	var op pgtype.UUID
	if req.Op == nil || op.Scan(*req.Op) != nil || op.String() != *req.Op || op.Bytes == [16]byte{} {
		return nil, failure(http.StatusBadRequest)
	}
	result, err := l.notes.Rename(l.ctx, repository.Edit{
		Actor: l.actor, ID: *req.ID, Expected: *req.Expected, Op: op.Bytes, Title: *req.Title,
	})
	switch {
	case errors.Is(err, repository.ErrConflict):
		return nil, failure(http.StatusConflict)
	case errors.Is(err, repository.ErrUnavailable):
		return nil, failure(http.StatusServiceUnavailable)
	case errors.Is(err, context.DeadlineExceeded):
		return nil, failure(http.StatusGatewayTimeout)
	case err != nil:
		return nil, err
	}
	return &types.RenameNoteResponse{Revision: result.Revision}, nil
}
