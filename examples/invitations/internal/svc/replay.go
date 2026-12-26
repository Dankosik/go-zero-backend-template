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

type receiptFormat[T any] struct {
	httpStatus      int
	responseVersion int
}

var (
	createReceipt = receiptFormat[api.Created]{httpStatus: http.StatusCreated, responseVersion: responseV1}
	resendReceipt = receiptFormat[ResendAccepted]{httpStatus: http.StatusAccepted, responseVersion: responseV1}
)

func (format receiptFormat[T]) encode(input string, result T) (idempotency.Receipt, error) {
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
		ResponseVersion: format.responseVersion, HTTPStatus: format.httpStatus, Response: response,
	}, nil
}

func (format receiptFormat[T]) decodeResponse(saved idempotency.Receipt) (T, error) {
	var result T
	if saved.ResponseVersion != format.responseVersion || saved.HTTPStatus != format.httpStatus ||
		json.Unmarshal(saved.Response, &result, json.RejectUnknownMembers(true)) != nil {
		var zero T
		return zero, idempotency.ErrUnresolved
	}
	return result, nil
}

func decodeIntentV1(version int, intent jsontext.Value) (string, error) {
	var original string
	if version != comparisonV1 || json.Unmarshal(intent, &original) != nil {
		return "", idempotency.ErrUnresolved
	}
	return original, nil
}

func replay(ctx context.Context, db idempotency.RowQuerier, actor Actor, saved idempotency.Receipt, email string) (api.Created, error) {
	created, err := createReceipt.decodeResponse(saved)
	if err != nil || !strict.ValidUUID(created.ID) {
		return api.Created{}, idempotency.ErrUnresolved
	}
	if err := authorizeReplay(ctx, db, actor, CreateInvitation, created.ID); err != nil {
		return api.Created{}, err
	}
	_, err = saved.Match(func(version int, intent jsontext.Value) (bool, error) {
		original, err := decodeIntentV1(version, intent)
		if err != nil || original == "" {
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
	if !rec.member.allowsInvitationAction(action, actor, rec.target) {
		return ErrReplayDenied
	}
	return nil
}
