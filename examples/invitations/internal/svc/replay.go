package svc

import (
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"example.com/backend/examples/invitations/internal/types"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/runtime/strict"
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

func (Invitations) lookup(ctx context.Context, db postgres.Observer, conn *pgxpool.Conn, actor Actor, scope idempotency.Scope, email string) (types.Created, bool, error) {
	start := time.Now()
	saved, err := idempotency.Lookup(ctx, conn, scope)
	if errors.Is(err, pgx.ErrNoRows) {
		return types.Created{}, false, nil
	}
	var result types.Created
	if err == nil {
		result, err = replay(ctx, conn, actor, saved, email)
	}
	conn.Release()
	if err := db.Observe(ctx, "replay", start, err); err != nil {
		return types.Created{}, false, err
	}
	return result, true, nil
}

func replay(ctx context.Context, db idempotency.RowQuerier, actor Actor, saved idempotency.Receipt, email string) (types.Created, error) {
	var created types.Created
	if saved.ResponseVersion != 1 || saved.HTTPStatus != http.StatusCreated ||
		jsonv2.Unmarshal(saved.Response, &created, jsonv2.RejectUnknownMembers(true)) != nil || !strict.ValidUUID(created.ID) {
		return types.Created{}, idempotency.ErrUnresolved
	}
	if err := AuthorizeReplay(ctx, db, actor, created.ID); err != nil {
		return types.Created{}, err
	}
	_, err := saved.Match(func(version int, intent json.RawMessage) (bool, error) {
		var original string
		if version != 1 || jsonv2.Unmarshal(intent, &original) != nil || original == "" {
			return false, idempotency.ErrUnresolved
		}
		return original == email, nil
	})
	if err != nil {
		return types.Created{}, err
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
