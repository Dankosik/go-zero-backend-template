package handler

import (
	"context"
	"errors"
	"net/http"
	"slices"

	"example.com/backend/examples/booking/internal/svc"
	"example.com/backend/examples/booking/internal/types"
	"example.com/backend/internal/platform/idempotency"
	"example.com/backend/internal/platform/identity/bearer"
	"example.com/backend/internal/platform/postgres"
	"example.com/backend/internal/platform/web"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type staff struct {
	id     uuid.UUID
	office string
}

func employee(w http.ResponseWriter, r *http.Request, s *svc.ServiceContext) (staff, bool) {
	id, err := s.Customer(r.Context())
	if errors.Is(err, pgx.ErrNoRows) {
		web.Problem(w, http.StatusForbidden)
		return staff{}, false
	}
	if err != nil {
		problem(w, r, err)
		return staff{}, false
	}
	member := staff{id: id}
	err = s.Pool.QueryRow(r.Context(), "SELECT office FROM office_staff WHERE customer_id = $1", id).Scan(&member.office)
	if errors.Is(err, pgx.ErrNoRows) {
		web.Problem(w, http.StatusForbidden)
		return staff{}, false
	}
	if err != nil {
		problem(w, r, err)
		return staff{}, false
	}
	return member, true
}

const visible = `FROM reservations r JOIN office_staff m USING (office)
	WHERE m.customer_id = $1 AND m.office = $2 AND
	((r.customer_id = $1 AND r.room = ANY(m.rooms)) OR r.room = ANY(m.manages))`

func GetReservationHandler(s *svc.ServiceContext) http.HandlerFunc {
	bind := web.Bind[types.GetReservationRequest]()
	return func(w http.ResponseWriter, r *http.Request) {
		member, ok := employee(w, r, s)
		var req types.GetReservationRequest
		if !ok || !bind(w, r, 0, &req) {
			return
		}
		id, err := uuid.Parse(req.ID)
		if err != nil || id == uuid.Nil || id.String() != req.ID || r.URL.RawQuery != "" || len(r.Header.Values("Idempotency-Key")) != 0 {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		result := types.Reservation{ID: req.ID}
		err = s.Pool.QueryRow(r.Context(), "SELECT r.room "+visible+" AND r.reservation_id = $3",
			member.id, member.office, id).Scan(&result.Room)
		if errors.Is(err, pgx.ErrNoRows) {
			web.Problem(w, http.StatusNotFound)
			return
		}
		if err != nil {
			problem(w, r, err)
			return
		}
		web.JSON(w, http.StatusOK, result, "")
	}
}

func CreateReservationHandler(s *svc.ServiceContext) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		caller, ok := identity.Caller(r.Context())
		if !ok || !caller.HasScope("booking.write") {
			web.Problem(w, http.StatusForbidden)
			return
		}
		member, ok := employee(w, r, s)
		if !ok {
			return
		}
		key, err := idempotency.Key(r.Header)
		if err != nil {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		var req types.CreateReservationRequest
		if !web.Decode(w, r, s.MaxBytes, &req) {
			return
		}
		if req.Room == "" {
			web.Problem(w, http.StatusBadRequest)
			return
		}
		id, err := reserve(r.Context(), s.Pool, member, key, req.Room, s.AfterReserve)
		if err != nil {
			problem(w, r, err)
			return
		}
		web.JSON(w, http.StatusCreated, types.Created{ID: id}, "/v1/reservations/"+id)
	}
}

var (
	errRoomDenied = errors.New("room access denied")
	errOccupied   = errors.New("room occupied")
)

func reserve(ctx context.Context, pool *pgxpool.Pool, member staff, key, room string, afterReserve func(context.Context, pgx.Tx, string) error) (string, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return "", err
	}
	defer func() { _ = postgres.Rollback(ctx, tx) }()
	var rooms []string
	err = tx.QueryRow(ctx, `SELECT rooms FROM office_staff
		WHERE customer_id = $1 AND office = $2 FOR UPDATE`, member.id, member.office).Scan(&rooms)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", errRoomDenied
	}
	if err != nil {
		return "", err
	}
	if !slices.Contains(rooms, room) {
		return "", errRoomDenied
	}
	var id, original string
	err = tx.QueryRow(ctx, `SELECT reservation_id, room FROM reservations
		WHERE customer_id = $1 AND office = $2 AND request_key = $3`, member.id, member.office, key).Scan(&id, &original)
	if err == nil {
		if !slices.Contains(rooms, original) {
			return "", errRoomDenied
		}
		if original != room {
			return "", idempotency.ErrMismatch
		}
		return id, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", err
	}
	err = tx.QueryRow(ctx, `INSERT INTO reservations (customer_id, office, request_key, room)
		VALUES ($1, $2, $3, $4) ON CONFLICT (office, room) DO NOTHING RETURNING reservation_id`,
		member.id, member.office, key, room).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", errOccupied
	}
	if err != nil {
		return "", err
	}
	if afterReserve != nil {
		if err := afterReserve(ctx, tx, id); err != nil {
			return "", err
		}
	}
	if err := postgres.Commit(ctx, tx); err != nil {
		return "", err
	}
	return id, nil
}

func problem(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, postgres.ErrCommitUnknown):
		web.OutcomeUnknown(w)
	case errors.Is(err, identity.ErrInvalid):
		web.Problem(w, http.StatusUnauthorized)
	case errors.Is(err, errRoomDenied):
		web.Problem(w, http.StatusForbidden)
	case errors.Is(err, errOccupied):
		web.Problem(w, http.StatusConflict)
	case errors.Is(err, idempotency.ErrMismatch):
		web.PayloadMismatch(w)
	case errors.Is(err, context.DeadlineExceeded):
		web.Problem(w, http.StatusGatewayTimeout)
	case errors.Is(err, context.Canceled):
		if r.Context().Err() == nil {
			web.Problem(w, http.StatusInternalServerError)
		}
	default:
		web.DependencyUnavailable(w)
	}
}
