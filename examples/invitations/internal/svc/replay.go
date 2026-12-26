package svc

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"net/http"

	"example.com/backend/examples/invitations/internal/api"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/runtime/strict"
)

const (
	comparisonV1 = 1
	responseV1   = 1
)

func receipt(created api.Created, email string) (idempotency.Receipt, error) {
	intent, err := json.Marshal(email)
	if err != nil {
		return idempotency.Receipt{}, err
	}
	response, err := json.Marshal(created)
	if err != nil {
		return idempotency.Receipt{}, err
	}
	return idempotency.Receipt{
		ComparisonVersion: comparisonV1, Intent: intent,
		ResponseVersion: responseV1, HTTPStatus: http.StatusCreated, Response: response,
	}, nil
}

func replay(ctx context.Context, db idempotency.RowQuerier, actor Actor, saved idempotency.Receipt, email string) (api.Created, error) {
	var created api.Created
	if saved.ResponseVersion != responseV1 || saved.HTTPStatus != http.StatusCreated ||
		json.Unmarshal(saved.Response, &created, json.RejectUnknownMembers(true)) != nil || !strict.ValidUUID(created.ID) {
		return api.Created{}, idempotency.ErrUnresolved
	}
	if err := AuthorizeReplay(ctx, db, actor, created.ID); err != nil {
		return api.Created{}, err
	}
	_, err := saved.Match(func(version int, intent jsontext.Value) (bool, error) {
		var original string
		if version != comparisonV1 || json.Unmarshal(intent, &original) != nil || original == "" {
			return false, idempotency.ErrUnresolved
		}
		return original == email, nil
	})
	if err != nil {
		return api.Created{}, err
	}
	return created, nil
}

func AuthorizeReplay(ctx context.Context, db idempotency.RowQuerier, actor Actor, savedID string) error {
	rec, err := invitation(ctx, db, actor, savedID)
	if errors.Is(err, ErrNotFound) {
		return ErrReplayDenied
	}
	if err != nil {
		return sourceError(ctx, err)
	}
	if !rec.member.Allows(CreateInvitation) || !rec.member.CanReadInvitation(actor, rec.target) {
		return ErrReplayDenied
	}
	return nil
}
