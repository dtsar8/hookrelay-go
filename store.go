// All SQL lives here (runtime queries, database/sql over pgx stdlib).
// Mirrors the Rust reference implementation's queries and transactions.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

var ErrNotFound = errors.New("not found")

type Endpoint struct {
	ID              string    `json:"id"`
	URL             string    `json:"url"`
	Secret          string    `json:"-"`
	Description     *string   `json:"description,omitempty"`
	Active          bool      `json:"active"`
	RateLimitPerMin *int      `json:"rate_limit_per_min"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}

type Event struct {
	ID             string          `json:"id"`
	EventType      string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	IdempotencyKey *string         `json:"idempotency_key"`
	CreatedAt      time.Time       `json:"created_at"`
}

type Delivery struct {
	ID            string    `json:"id"`
	EventID       string    `json:"event_id"`
	EndpointID    string    `json:"endpoint_id"`
	Status        string    `json:"status"`
	AttemptCount  int       `json:"attempt_count"`
	NextAttemptAt time.Time `json:"next_attempt_at"`
	LastError     *string   `json:"last_error"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

type Attempt struct {
	ID              string    `json:"id"`
	DeliveryID      string    `json:"delivery_id"`
	AttemptNumber   int       `json:"attempt_number"`
	Status          string    `json:"status"`
	ResponseCode    *int      `json:"response_code"`
	ResponseExcerpt *string   `json:"response_excerpt"`
	Error           *string   `json:"error"`
	LatencyMs       int       `json:"latency_ms"`
	AttemptedAt     time.Time `json:"attempted_at"`
}

type ClaimedDelivery struct {
	Delivery
	EventType       string
	Payload         json.RawMessage
	IdempotencyKey  *string
	EndpointURL     string
	EndpointSecret  string
	EndpointActive  bool
	RateLimitPerMin *int
}

type DLQEntry struct {
	ID          string     `json:"id"`
	DeliveryID  string     `json:"delivery_id"`
	EventID     string     `json:"event_id"`
	EndpointID  string     `json:"endpoint_id"`
	Reason      string     `json:"reason"`
	CreatedAt   time.Time  `json:"created_at"`
	ReplayedAt  *time.Time `json:"replayed_at"`
	EventType   string     `json:"event_type"`
	EndpointURL string     `json:"endpoint_url"`
}

type Store struct{ db *sql.DB }

const endpointCols = `id,url,secret,description,active,rate_limit_per_min,created_at,updated_at`
const eventCols = `id,event_type,payload,idempotency_key,created_at`
const deliveryCols = `id,event_id,endpoint_id,status,attempt_count,next_attempt_at,last_error,created_at,updated_at`
const attemptCols = `id,delivery_id,attempt_number,status,response_code,response_excerpt,error,latency_ms,attempted_at`

func scanEndpoint(row interface{ Scan(...any) error }) (Endpoint, error) {
	var e Endpoint
	err := row.Scan(&e.ID, &e.URL, &e.Secret, &e.Description, &e.Active, &e.RateLimitPerMin, &e.CreatedAt, &e.UpdatedAt)
	return e, err
}

func scanEvent(row interface{ Scan(...any) error }) (Event, error) {
	var e Event
	err := row.Scan(&e.ID, &e.EventType, &e.Payload, &e.IdempotencyKey, &e.CreatedAt)
	return e, err
}

func scanDelivery(row interface{ Scan(...any) error }) (Delivery, error) {
	var d Delivery
	err := row.Scan(&d.ID, &d.EventID, &d.EndpointID, &d.Status, &d.AttemptCount, &d.NextAttemptAt, &d.LastError, &d.CreatedAt, &d.UpdatedAt)
	return d, err
}

func scanAttempt(row interface{ Scan(...any) error }) (Attempt, error) {
	var a Attempt
	err := row.Scan(&a.ID, &a.DeliveryID, &a.AttemptNumber, &a.Status, &a.ResponseCode, &a.ResponseExcerpt, &a.Error, &a.LatencyMs, &a.AttemptedAt)
	return a, err
}

func (s *Store) CreateEndpoint(ctx context.Context, url, secret string, desc *string, rate *int) (Endpoint, error) {
	row := s.db.QueryRowContext(ctx,
		`INSERT INTO endpoints (url,secret,description,rate_limit_per_min) VALUES ($1,$2,$3,$4) RETURNING `+endpointCols,
		url, secret, desc, rate)
	return scanEndpoint(row)
}

func (s *Store) ListEndpoints(ctx context.Context) ([]Endpoint, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+endpointCols+` FROM endpoints ORDER BY created_at`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Endpoint
	for rows.Next() {
		e, err := scanEndpoint(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *Store) GetEndpoint(ctx context.Context, id string) (Endpoint, error) {
	e, err := scanEndpoint(s.db.QueryRowContext(ctx, `SELECT `+endpointCols+` FROM endpoints WHERE id=$1`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return e, ErrNotFound
	}
	return e, err
}

func (s *Store) UpdateEndpoint(ctx context.Context, id string, active *bool, url *string) (Endpoint, error) {
	e, err := scanEndpoint(s.db.QueryRowContext(ctx,
		`UPDATE endpoints SET active=COALESCE($2,active), url=COALESCE($3,url), updated_at=now() WHERE id=$1 RETURNING `+endpointCols,
		id, active, url))
	if errors.Is(err, sql.ErrNoRows) {
		return e, ErrNotFound
	}
	return e, err
}

// CreateEventWithDeliveries inserts event+fan-out in one transaction.
// On idempotency conflict returns the existing event with replay=true.
func (s *Store) CreateEventWithDeliveries(ctx context.Context, eventType string, payload json.RawMessage, idemKey *string, endpointIDs []string) (Event, []Delivery, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Event{}, nil, false, err
	}
	defer tx.Rollback()

	var ev Event
	err = scanEventInto(tx.QueryRowContext(ctx,
		`INSERT INTO events (event_type,payload,idempotency_key) VALUES ($1,$2,$3)
		 ON CONFLICT (idempotency_key) DO NOTHING RETURNING `+eventCols,
		eventType, payload, idemKey), &ev)
	replay := false
	if errors.Is(err, sql.ErrNoRows) {
		replay = true
		ev, err = scanEvent(tx.QueryRowContext(ctx, `SELECT `+eventCols+` FROM events WHERE idempotency_key=$1`, *idemKey))
		if err != nil {
			return Event{}, nil, false, err
		}
	} else if err != nil {
		return Event{}, nil, false, err
	}

	if !replay {
		for _, eid := range endpointIDs {
			d, err := scanDelivery(tx.QueryRowContext(ctx,
				`INSERT INTO deliveries (event_id,endpoint_id) VALUES ($1,$2) RETURNING `+deliveryCols, ev.ID, eid))
			if err != nil {
				return Event{}, nil, false, err
			}
			_ = d
		}
	}
	deliveries, err := queryDeliveries(ctx, tx, ev.ID)
	if err != nil {
		return Event{}, nil, false, err
	}
	if err := tx.Commit(); err != nil {
		return Event{}, nil, false, err
	}
	return ev, deliveries, replay, nil
}

func scanEventInto(row *sql.Row, e *Event) error {
	return row.Scan(&e.ID, &e.EventType, &e.Payload, &e.IdempotencyKey, &e.CreatedAt)
}

type querier interface {
	QueryContext(ctx context.Context, q string, args ...any) (*sql.Rows, error)
}

func queryDeliveries(ctx context.Context, q querier, eventID string) ([]Delivery, error) {
	rows, err := q.QueryContext(ctx, `SELECT `+deliveryCols+` FROM deliveries WHERE event_id=$1 ORDER BY created_at`, eventID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Delivery
	for rows.Next() {
		d, err := scanDelivery(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

func (s *Store) GetEvent(ctx context.Context, id string) (Event, error) {
	e, err := scanEvent(s.db.QueryRowContext(ctx, `SELECT `+eventCols+` FROM events WHERE id=$1`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return e, ErrNotFound
	}
	return e, err
}

func (s *Store) ListEvents(ctx context.Context, limit, offset int) ([]Event, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+eventCols+` FROM events ORDER BY created_at DESC LIMIT $1 OFFSET $2`, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		e, err := scanEvent(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *Store) DeliveriesForEvent(ctx context.Context, eventID string) ([]Delivery, error) {
	return queryDeliveries(ctx, s.db, eventID)
}

func (s *Store) AttemptsForEvent(ctx context.Context, eventID string) ([]Attempt, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+attemptCols+` FROM attempts WHERE event_id=$1 ORDER BY attempted_at, attempt_number`, eventID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Attempt
	for rows.Next() {
		a, err := scanAttempt(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// ClaimDeliveries atomically claims due deliveries; rows stuck in_flight
// >5min (crashed worker) are reclaimed. At-least-once: receivers dedupe on event id.
func (s *Store) ClaimDeliveries(ctx context.Context, limit int) ([]ClaimedDelivery, error) {
	rows, err := s.db.QueryContext(ctx, `
		WITH claimed AS (
			SELECT id,event_id,endpoint_id FROM deliveries
			WHERE (status IN ('pending','retry_scheduled') AND next_attempt_at <= now())
			   OR (status='in_flight' AND updated_at < now() - interval '5 minutes')
			ORDER BY next_attempt_at, created_at LIMIT $1 FOR UPDATE SKIP LOCKED
		)
		UPDATE deliveries d SET status='in_flight', updated_at=now()
		FROM claimed c, events e, endpoints ep
		WHERE d.id=c.id AND e.id=c.event_id AND ep.id=c.endpoint_id
		RETURNING d.id,d.event_id,d.endpoint_id,d.status,d.attempt_count,d.next_attempt_at,d.last_error,d.created_at,d.updated_at,
		          e.event_type,e.payload,e.idempotency_key,ep.url,ep.secret,ep.active,ep.rate_limit_per_min`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ClaimedDelivery
	for rows.Next() {
		var c ClaimedDelivery
		err := rows.Scan(&c.ID, &c.EventID, &c.EndpointID, &c.Status, &c.AttemptCount, &c.NextAttemptAt, &c.LastError, &c.CreatedAt, &c.UpdatedAt,
			&c.EventType, &c.Payload, &c.IdempotencyKey, &c.EndpointURL, &c.EndpointSecret, &c.EndpointActive, &c.RateLimitPerMin)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

type AttemptOutcome struct {
	DeliveryID      string
	EventID         string
	EndpointID      string
	AttemptNumber   int
	ResponseCode    *int
	ResponseExcerpt *string
	Error           *string
	LatencyMs       int
}

func (s *Store) recordAttemptTx(ctx context.Context, tx *sql.Tx, o AttemptOutcome, status string) error {
	_, err := tx.ExecContext(ctx,
		`INSERT INTO attempts (delivery_id,event_id,endpoint_id,attempt_number,status,response_code,response_excerpt,error,latency_ms)
		 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
		o.DeliveryID, o.EventID, o.EndpointID, o.AttemptNumber, status, o.ResponseCode, o.ResponseExcerpt, o.Error, o.LatencyMs)
	return err
}

func (s *Store) RecordSuccess(ctx context.Context, o AttemptOutcome) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := s.recordAttemptTx(ctx, tx, o, OutcomeSuccess); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE deliveries SET status='delivered', attempt_count=$2, last_error=NULL, updated_at=now() WHERE id=$1`,
		o.DeliveryID, o.AttemptNumber); err != nil {
		return err
	}
	return tx.Commit()
}

// RecordFailure: exactly one of retryAt / dlqReason must be set.
func (s *Store) RecordFailure(ctx context.Context, o AttemptOutcome, retryAt *time.Time, dlqReason *string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := s.recordAttemptTx(ctx, tx, o, OutcomeFailed); err != nil {
		return err
	}
	if retryAt != nil {
		_, err = tx.ExecContext(ctx,
			`UPDATE deliveries SET status='retry_scheduled', attempt_count=$2, next_attempt_at=$3, last_error=$4, updated_at=now() WHERE id=$1`,
			o.DeliveryID, o.AttemptNumber, *retryAt, o.Error)
	} else {
		reason := "failed"
		if dlqReason != nil {
			reason = *dlqReason
		}
		if _, err = tx.ExecContext(ctx,
			`INSERT INTO dlq (delivery_id,event_id,endpoint_id,reason) VALUES ($1,$2,$3,$4)
			 ON CONFLICT (delivery_id) WHERE replayed_at IS NULL DO NOTHING`,
			o.DeliveryID, o.EventID, o.EndpointID, reason); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx,
			`UPDATE deliveries SET status='dlq', attempt_count=$2, last_error=$3, updated_at=now() WHERE id=$1`,
			o.DeliveryID, o.AttemptNumber, o.Error)
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) Reschedule(ctx context.Context, deliveryID string, when time.Time) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE deliveries SET status='retry_scheduled', next_attempt_at=$2, updated_at=now() WHERE id=$1`, deliveryID, when)
	return err
}

func (s *Store) CancelDelivery(ctx context.Context, deliveryID, reason string) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE deliveries SET status='cancelled', last_error=$2, updated_at=now() WHERE id=$1`, deliveryID, reason)
	return err
}

func (s *Store) ListDLQ(ctx context.Context, includeReplayed bool, limit int) ([]DLQEntry, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT d.id,d.delivery_id,d.event_id,d.endpoint_id,d.reason,d.created_at,d.replayed_at,e.event_type,ep.url
		FROM dlq d JOIN events e ON e.id=d.event_id JOIN endpoints ep ON ep.id=d.endpoint_id
		WHERE ($1 OR d.replayed_at IS NULL) ORDER BY d.created_at DESC LIMIT $2`, includeReplayed, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []DLQEntry
	for rows.Next() {
		var e DLQEntry
		if err := rows.Scan(&e.ID, &e.DeliveryID, &e.EventID, &e.EndpointID, &e.Reason, &e.CreatedAt, &e.ReplayedAt, &e.EventType, &e.EndpointURL); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

const (
	ReplayOK = iota
	ReplayAlready
	ReplayNotFound
)

func (s *Store) ReplayDLQ(ctx context.Context, id string) (string, int, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return "", ReplayNotFound, err
	}
	defer tx.Rollback()
	var deliveryID string
	var replayedAt *time.Time
	err = tx.QueryRowContext(ctx, `SELECT delivery_id,replayed_at FROM dlq WHERE id=$1 FOR UPDATE`, id).Scan(&deliveryID, &replayedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ReplayNotFound, nil
	}
	if err != nil {
		return "", ReplayNotFound, err
	}
	if replayedAt != nil {
		return deliveryID, ReplayAlready, nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE dlq SET replayed_at=now() WHERE id=$1`, id); err != nil {
		return "", ReplayNotFound, err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE deliveries SET status='pending', attempt_count=0, next_attempt_at=now(), last_error=NULL, updated_at=now() WHERE id=$1`, deliveryID); err != nil {
		return "", ReplayNotFound, err
	}
	return deliveryID, ReplayOK, tx.Commit()
}

func (s *Store) PurgeDLQ(ctx context.Context, id string) (int, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return ReplayNotFound, err
	}
	defer tx.Rollback()
	var deliveryID string
	var replayedAt *time.Time
	err = tx.QueryRowContext(ctx, `SELECT delivery_id,replayed_at FROM dlq WHERE id=$1 FOR UPDATE`, id).Scan(&deliveryID, &replayedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return ReplayNotFound, nil
	}
	if err != nil {
		return ReplayNotFound, err
	}
	if replayedAt != nil {
		return ReplayAlready, nil
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM dlq WHERE id=$1`, id); err != nil {
		return ReplayNotFound, err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE deliveries SET status='cancelled', last_error='purged from DLQ', updated_at=now() WHERE id=$1`, deliveryID); err != nil {
		return ReplayNotFound, err
	}
	return ReplayOK, tx.Commit()
}
