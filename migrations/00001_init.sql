-- +goose Up
-- +goose StatementBegin
CREATE TABLE endpoints (
    id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    url        TEXT        NOT NULL,
    secret     TEXT        NOT NULL,
    is_active  BOOLEAN     NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE events (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    endpoint_id     UUID        NOT NULL REFERENCES endpoints (id),
    idempotency_key TEXT        NOT NULL UNIQUE,
    event_type      TEXT        NOT NULL,
    payload         JSONB       NOT NULL,
    status          TEXT        NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'processing', 'delivered', 'failed')),
    attempts        INT         NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts    INT         NOT NULL DEFAULT 5 CHECK (max_attempts BETWEEN 1 AND 20),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_until    TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE delivery_attempts (
    id             BIGSERIAL PRIMARY KEY,
    event_id       UUID        NOT NULL REFERENCES events (id) ON DELETE CASCADE,
    attempt_number INT         NOT NULL CHECK (attempt_number > 0),
    http_status    INT,
    response_body  TEXT,
    error_message  TEXT,
    duration_ms    INT         NOT NULL CHECK (duration_ms >= 0),
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX idx_events_ready
    ON events (next_attempt_at)
    WHERE status = 'pending';

CREATE INDEX idx_events_stuck
    ON events (locked_until)
    WHERE status = 'processing';

CREATE INDEX idx_delivery_attempts_event_id
    ON delivery_attempts (event_id);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP INDEX IF EXISTS idx_delivery_attempts_event_id;
DROP INDEX IF EXISTS idx_events_stuck;
DROP INDEX IF EXISTS idx_events_ready;

DROP TABLE IF EXISTS delivery_attempts;
DROP TABLE IF EXISTS events;
DROP TABLE IF EXISTS endpoints;
-- +goose StatementEnd