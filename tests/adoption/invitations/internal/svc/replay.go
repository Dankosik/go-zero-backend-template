package svc

import (
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"net/http"
	"time"

	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/tests/adoption/invitations/internal/types"

	"github.com/jackc/pgx/v5"
)

func receipt(created types.Created, email string) (idempotency.Receipt, error) {
	intent, err := jsonv2.Marshal(email)
	if err != nil {
		return idempotency.Receipt{}, err
	}
	response, err := jsonv2.Marshal(created)
	if err != nil {
		return idempotency.Receipt{}, err
	}
	return idempotency.Receipt{
		ComparisonVersion: 1, Intent: intent, ResponseVersion: 1, HTTPStatus: http.StatusCreated, Response: response,
	}, nil
}

func deferUntilAuthorized(int, json.RawMessage) (bool, error) {
	return true, nil
}

func (inv Invitations) lookup(ctx context.Context, actor Actor, scope idempotency.Scope, email string) (types.Created, bool, error) {
	conn, err := inv.acquire(ctx)
	if err != nil {
		return types.Created{}, false, err
	}
	start := time.Now()
	saved, err := idempotency.Lookup(ctx, conn, scope, deferUntilAuthorized)
	if errors.Is(err, pgx.ErrNoRows) {
		conn.Release()
		return types.Created{}, false, nil
	}
	var result types.Created
	if err == nil {
		result, err = replay(ctx, conn, actor, saved, email)
	}
	conn.Release()
	if err = inv.classifyAndObserve(ctx, "replay", start, err); err != nil {
		return types.Created{}, false, err
	}
	return result, true, nil
}

func replay(ctx context.Context, db idempotency.RowQuerier, actor Actor, saved idempotency.Receipt, email string) (types.Created, error) {
	var created types.Created
	if saved.ResponseVersion != 1 || saved.HTTPStatus != http.StatusCreated ||
		jsonv2.Unmarshal(saved.Response, &created, jsonv2.RejectUnknownMembers(true)) != nil || !validScopeID(created.ID) {
		return types.Created{}, idempotency.ErrUnresolved
	}
	if err := AuthorizeReplay(ctx, db, actor, created.ID); err != nil {
		return types.Created{}, err
	}
	var original string
	if saved.ComparisonVersion != 1 || jsonv2.Unmarshal(saved.Intent, &original) != nil || original == "" {
		return types.Created{}, idempotency.ErrUnresolved
	}
	if original != email {
		return types.Created{}, idempotency.ErrMismatch
	}
	return created, nil
}

func AuthorizeReplay(ctx context.Context, db idempotency.RowQuerier, actor Actor, savedID string) error {
	_, member, target, err := invitation(ctx, db, actor, savedID)
	if errors.Is(err, ErrNotFound) {
		return ErrReplayDenied
	}
	if err != nil {
		return sourceError(err)
	}
	if !member.Allows(CreateInvitation) || !member.CanReadInvitation(actor, target) {
		return ErrReplayDenied
	}
	return nil
}
