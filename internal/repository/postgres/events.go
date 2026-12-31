package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/KlevitskyVl/WebHook/internal/domain"
)

const pgForeignKeyViolation = "23503"

func (r *Repository) CreateEvent(ctx context.Context, params domain.CreateEventParams) (domain.Event, bool, error) {
	const insertQuery = `
		INSERT INTO events (endpoint_id, idempotency_key, event_type, payload, max_attempts)
		VALUES ($1, $2, $3, $4::jsonb, $5)
		ON CONFLICT (idempotency_key) DO NOTHING
		RETURNING id, endpoint_id, idempotency_key, event_type, payload,
		          status, attempts, max_attempts, next_attempt_at, locked_until,
		          created_at, updated_at
	`

	var ev domain.Event
	err := r.pool.QueryRow(ctx, insertQuery,
		params.EndpointID,
		params.IdempotencyKey,
		params.EventType,
		[]byte(params.Payload),
		params.MaxAttempts,
	).Scan(
		&ev.ID,
		&ev.EndpointID,
		&ev.IdempotencyKey,
		&ev.EventType,
		&ev.Payload,
		&ev.Status,
		&ev.Attempts,
		&ev.MaxAttempts,
		&ev.NextAttemptAt,
		&ev.LockedUntil,
		&ev.CreatedAt,
		&ev.UpdatedAt,
	)
	if err == nil {
		return ev, true, nil
	}

	if errors.Is(err, pgx.ErrNoRows) {
		existing, getErr := r.getEventByIdempotencyKey(ctx, params.IdempotencyKey)
		if getErr != nil {
			return domain.Event{}, false, getErr
		}
		return existing, false, nil
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == pgForeignKeyViolation {
		return domain.Event{}, false, domain.ErrEndpointNotFound
	}

	return domain.Event{}, false, fmt.Errorf("insert event: %w", err)
}

func (r *Repository) getEventByIdempotencyKey(ctx context.Context, key string) (domain.Event, error) {
	const query = `
		SELECT id, endpoint_id, idempotency_key, event_type, payload,
		       status, attempts, max_attempts, next_attempt_at, locked_until,
		       created_at, updated_at
		FROM events
		WHERE idempotency_key = $1
	`

	var ev domain.Event
	err := r.pool.QueryRow(ctx, query, key).Scan(
		&ev.ID,
		&ev.EndpointID,
		&ev.IdempotencyKey,
		&ev.EventType,
		&ev.Payload,
		&ev.Status,
		&ev.Attempts,
		&ev.MaxAttempts,
		&ev.NextAttemptAt,
		&ev.LockedUntil,
		&ev.CreatedAt,
		&ev.UpdatedAt,
	)
	if err != nil {
		return domain.Event{}, fmt.Errorf("get event by idempotency key: %w", err)
	}

	return ev, nil
}

func (r *Repository) GetEventWithAttempts(ctx context.Context, id uuid.UUID) (domain.EventWithAttempts, error) {
	const eventQuery = `
		SELECT id, endpoint_id, idempotency_key, event_type, payload,
		       status, attempts, max_attempts, next_attempt_at, locked_until,
		       created_at, updated_at
		FROM events
		WHERE id = $1
	`

	var res domain.EventWithAttempts
	err := r.pool.QueryRow(ctx, eventQuery, id).Scan(
		&res.ID,
		&res.EndpointID,
		&res.IdempotencyKey,
		&res.EventType,
		&res.Payload,
		&res.Status,
		&res.Attempts,
		&res.MaxAttempts,
		&res.NextAttemptAt,
		&res.LockedUntil,
		&res.CreatedAt,
		&res.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.EventWithAttempts{}, domain.ErrNotFound
		}
		return domain.EventWithAttempts{}, fmt.Errorf("get event: %w", err)
	}

	const attemptsQuery = `
		SELECT id, event_id, attempt_number, http_status, response_body,
		       error_message, duration_ms, created_at
		FROM delivery_attempts
		WHERE event_id = $1
		ORDER BY attempt_number ASC
	`

	rows, err := r.pool.Query(ctx, attemptsQuery, id)
	if err != nil {
		return domain.EventWithAttempts{}, fmt.Errorf("query delivery attempts: %w", err)
	}
	defer rows.Close()

	res.DeliveryAttempts = make([]domain.DeliveryAttempt, 0)
	for rows.Next() {
		var a domain.DeliveryAttempt
		if err := rows.Scan(
			&a.ID,
			&a.EventID,
			&a.AttemptNumber,
			&a.HTTPStatus,
			&a.ResponseBody,
			&a.ErrorMessage,
			&a.DurationMs,
			&a.CreatedAt,
		); err != nil {
			return domain.EventWithAttempts{}, fmt.Errorf("scan delivery attempt: %w", err)
		}
		res.DeliveryAttempts = append(res.DeliveryAttempts, a)
	}
	if err := rows.Err(); err != nil {
		return domain.EventWithAttempts{}, fmt.Errorf("iterate delivery attempts: %w", err)
	}

	return res, nil
}

func (r *Repository) RetryEvent(ctx context.Context, id uuid.UUID) (domain.Event, error) {
	const retryQuery = `
		UPDATE events
		SET status = 'pending',
		    attempts = 0,
		    next_attempt_at = now(),
		    locked_until = NULL,
		    updated_at = now()
		WHERE id = $1
		  AND status = 'failed'
		RETURNING id, endpoint_id, idempotency_key, event_type, payload,
		          status, attempts, max_attempts, next_attempt_at, locked_until,
		          created_at, updated_at
	`

	var ev domain.Event
	err := r.pool.QueryRow(ctx, retryQuery, id).Scan(
		&ev.ID,
		&ev.EndpointID,
		&ev.IdempotencyKey,
		&ev.EventType,
		&ev.Payload,
		&ev.Status,
		&ev.Attempts,
		&ev.MaxAttempts,
		&ev.NextAttemptAt,
		&ev.LockedUntil,
		&ev.CreatedAt,
		&ev.UpdatedAt,
	)
	if err == nil {
		return ev, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return domain.Event{}, fmt.Errorf("retry event: %w", err)
	}

	var exists bool
	if err := r.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM events WHERE id = $1)`, id).Scan(&exists); err != nil {
		return domain.Event{}, fmt.Errorf("check event existence: %w", err)
	}
	if !exists {
		return domain.Event{}, domain.ErrNotFound
	}
	return domain.Event{}, domain.ErrEventNotFailed
}

func (r *Repository) ClaimEvents(ctx context.Context, batchSize int, lockTTL time.Duration) ([]domain.ClaimedEvent, error) {
	const claimQuery = `
		WITH claimed AS (
			SELECT e.id, ep.url AS endpoint_url, ep.secret AS endpoint_secret
			FROM events e
			JOIN endpoints ep ON ep.id = e.endpoint_id
			WHERE e.status = 'pending'
			  AND e.next_attempt_at <= now()
			  AND ep.is_active = TRUE
			ORDER BY e.next_attempt_at ASC
			LIMIT $1
			FOR UPDATE OF e SKIP LOCKED
		)
		UPDATE events e
		SET status = 'processing',
		    locked_until = now() + make_interval(secs => $2),
		    updated_at = now()
		FROM claimed c
		WHERE e.id = c.id
		RETURNING e.id, e.endpoint_id, e.idempotency_key, e.event_type, e.payload,
		          e.status, e.attempts, e.max_attempts, e.next_attempt_at, e.locked_until,
		          e.created_at, e.updated_at,
		          c.endpoint_url, c.endpoint_secret
	`

	rows, err := r.pool.Query(ctx, claimQuery, batchSize, lockTTL.Seconds())
	if err != nil {
		return nil, fmt.Errorf("claim events: %w", err)
	}
	defer rows.Close()

	claimed := make([]domain.ClaimedEvent, 0, batchSize)
	for rows.Next() {
		var item domain.ClaimedEvent
		if err := rows.Scan(
			&item.ID,
			&item.EndpointID,
			&item.IdempotencyKey,
			&item.EventType,
			&item.Payload,
			&item.Status,
			&item.Attempts,
			&item.MaxAttempts,
			&item.NextAttemptAt,
			&item.LockedUntil,
			&item.CreatedAt,
			&item.UpdatedAt,
			&item.EndpointURL,
			&item.EndpointSecret,
		); err != nil {
			return nil, fmt.Errorf("scan claimed event: %w", err)
		}
		claimed = append(claimed, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate claimed events: %w", err)
	}

	return claimed, nil
}

func (r *Repository) RecordDeliveryResult(ctx context.Context, params domain.RecordDeliveryParams) error {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback(ctx)

	const insertAttemptQuery = `
		INSERT INTO delivery_attempts (
			event_id, attempt_number, http_status, response_body, error_message, duration_ms
		)
		VALUES (
			$1,
			(SELECT COALESCE(MAX(attempt_number), 0) + 1 FROM delivery_attempts WHERE event_id = $1),
			$2, $3, $4, $5
		)
	`

	if _, err := tx.Exec(ctx, insertAttemptQuery,
		params.EventID,
		params.HTTPStatus,
		params.ResponseBody,
		params.ErrorMessage,
		params.DurationMs,
	); err != nil {
		return fmt.Errorf("insert delivery attempt: %w", err)
	}

	const updateEventQuery = `
		UPDATE events
		SET status = $2,
		    attempts = attempts + 1,
		    locked_until = NULL,
		    next_attempt_at = COALESCE($3, next_attempt_at),
		    updated_at = now()
		WHERE id = $1
	`

	if _, err := tx.Exec(ctx, updateEventQuery,
		params.EventID,
		params.NewStatus,
		params.NextAttemptAt,
	); err != nil {
		return fmt.Errorf("update event status: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit delivery result: %w", err)
	}

	return nil
}

func (r *Repository) ReleaseStuckEvents(ctx context.Context) (int64, error) {
	const query = `
		UPDATE events
		SET status = 'pending',
		    locked_until = NULL,
		    updated_at = now()
		WHERE status = 'processing'
		  AND locked_until <= now()
	`

	tag, err := r.pool.Exec(ctx, query)
	if err != nil {
		return 0, fmt.Errorf("release stuck events: %w", err)
	}

	return tag.RowsAffected(), nil
}
