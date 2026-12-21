package handler

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/web"
	"example.com/backend/tests/adoption/testdata/messaging/services/orders/internal/logic"
	"example.com/backend/tests/adoption/testdata/messaging/services/orders/internal/repository"

	"github.com/google/uuid"
	"github.com/zeromicro/go-zero/rest"
	"github.com/zeromicro/go-zero/rest/httpx"
)

type input struct {
	ProductID     string `json:"productId"`
	Quantity      int32  `json:"quantity"`
	AmountMinor   *int64 `json:"amountMinor"`
	Currency      string `json:"currency"`
	OfferRevision int64  `json:"offerRevision"`
}

func Register(server *rest.Server, drafts *logic.Drafts, limit int64, permissionFile string) {
	server.AddRoutes([]rest.Route{{Method: http.MethodPost, Path: "/v1/drafts", Handler: func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Values("Authorization")
		if len(auth) != 1 || auth[0] != "Bearer fixture-buyer" {
			web.CloseUnread(w, r)
			web.Problem(w, http.StatusUnauthorized)
			return
		}
		if permissionFile != "" && !hasGrant(permissionFile) {
			web.CloseUnread(w, r)
			web.Problem(w, http.StatusForbidden)
			return
		}
		key, err := idempotency.Key(r.Header)
		if err != nil {
			web.CloseUnread(w, r)
			web.Problem(w, http.StatusBadRequest)
			return
		}
		var body input
		if !web.Decode(w, r, limit, &body) {
			return
		}
		id, err := uuid.Parse(body.ProductID)
		if err != nil || id == uuid.Nil || id.String() != body.ProductID || body.Quantity < 1 || body.AmountMinor == nil ||
			*body.AmountMinor < 0 || body.Currency != "USD" || body.OfferRevision < 1 {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		if body.ProductID != "00000000-0000-4000-8000-000000000001" {
			web.Problem(w, http.StatusForbidden)
			return
		}
		req := repository.Request{
			TenantID:    "10000000-0000-4000-8000-000000000001",
			PrincipalID: "20000000-0000-4000-8000-000000000001",
			Key:         key, Intent: repository.Intent{
				ProductID: body.ProductID, Quantity: body.Quantity, AmountMinor: *body.AmountMinor,
				Currency: body.Currency, OfferRevision: body.OfferRevision,
			},
		}
		result, err := drafts.Create(r.Context(), req)
		switch {
		case err == nil:
			httpx.WriteJsonCtx(r.Context(), w, http.StatusCreated, result)
		case errors.Is(err, repository.ErrUnknown):
			web.OutcomeUnknown(w)
		case errors.Is(err, repository.ErrMismatch):
			web.PayloadMismatch(w)
		case errors.Is(err, logic.ErrInProgress):
			web.InProgress(w)
		case errors.Is(err, logic.ErrConflict):
			web.VersionConflict(w)
		case errors.Is(err, logic.ErrInvalidReply):
			web.Problem(w, http.StatusBadGateway)
		case errors.Is(err, context.DeadlineExceeded), errors.Is(r.Context().Err(), context.DeadlineExceeded):
			web.Problem(w, http.StatusGatewayTimeout)
		default:
			web.DependencyUnavailable(w)
		}
	}}})
}

func hasGrant(path string) bool {
	const allow = "allow"
	file, err := os.Open(path)
	if err != nil {
		return false
	}
	var grant [len(allow) + 1]byte
	n, err := io.ReadFull(file, grant[:])
	closeErr := file.Close()
	return err == io.ErrUnexpectedEOF && closeErr == nil && string(grant[:n]) == allow
}
