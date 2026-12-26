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

func receipt(status int, input string, result any) (idempotency.Receipt, error) {
	intent, err := json.Marshal(input)
	if err != nil {
		return idempotency.Receipt{}, err
	}
	response, err := json.Marshal(result)
	if err != nil {
		return idempotency.Receipt{}, err
	}
	return idempotency.Receipt{
		ComparisonVersion: comparisonV1, Intent: intent,
		ResponseVersion: responseV1, HTTPStatus: status, Response: response,
	}, nil
}

func replay(ctx context.Context, db idempotency.RowQuerier, actor Actor, saved idempotency.Receipt, email string) (api.Created, error) {
	var created api.Created
	if saved.ResponseVersion != responseV1 || saved.HTTPStatus != http.StatusCreated ||
		json.Unmarshal(saved.Response, &created, json.RejectUnknownMembers(true)) != nil || !strict.ValidUUID(created.ID) {
		return api.Created{}, idempotency.ErrUnresolved
	}
	if err := authorizeReplay(ctx, db, actor, CreateInvitation, created.ID); err != nil {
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

func authorizeReplay(ctx context.Context, db idempotency.RowQuerier, actor Actor, action Action, savedID string) error {
	rec, err := invitation(ctx, db, actor, savedID)
	if errors.Is(err, ErrNotFound) {
		return ErrReplayDenied
	}
	if err != nil {
		return sourceError(ctx, err)
	}
	if !rec.member.Allows(action) || !rec.member.CanReadInvitation(actor, rec.target) {
		return ErrReplayDenied
	}
	return nil
}
