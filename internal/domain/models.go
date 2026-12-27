package domain

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
)

type EventStatus string

const (
	EventStatusPending    EventStatus = "pending"
	EventStatusProcessing EventStatus = "processing"
	EventStatusDelivered  EventStatus = "delivered"
	EventStatusFailed     EventStatus = "failed"
)

var (
	ErrNotFound         = errors.New("resource not found")
	ErrEndpointNotFound = errors.New("endpoint not found")
	ErrConflict         = errors.New("conflict")
	ErrEventNotFailed   = errors.New("only failed events can be retried")
)

type Endpoint struct {
	ID        uuid.UUID `json:"id"`
	URL       string    `json:"url"`
	Secret    string    `json:"-"`
	IsActive  bool      `json:"is_active"`
	CreatedAt time.Time `json:"created_at"`
}

type Event struct {
	ID             uuid.UUID       `json:"id"`
	EndpointID     uuid.UUID       `json:"endpoint_id"`
	IdempotencyKey string          `json:"idempotency_key"`
	EventType      string          `json:"event_type"`
	Payload        json.RawMessage `json:"payload"`
	Status         EventStatus     `json:"status"`
	Attempts       int             `json:"attempts"`
	MaxAttempts    int             `json:"max_attempts"`
	NextAttemptAt  time.Time       `json:"next_attempt_at"`
	LockedUntil    *time.Time      `json:"locked_until,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
}

type DeliveryAttempt struct {
	ID            int64     `json:"-"`
	EventID       uuid.UUID `json:"-"`
	AttemptNumber int       `json:"attempt_number"`
	HTTPStatus    *int      `json:"http_status"`
	ResponseBody  *string   `json:"response_body"`
	ErrorMessage  *string   `json:"error_message"`
	DurationMs    int       `json:"duration_ms"`
	CreatedAt     time.Time `json:"created_at"`
}

type EventWithAttempts struct {
	Event
	DeliveryAttempts []DeliveryAttempt `json:"delivery_attempts"`
}

type ClaimedEvent struct {
	Event
	EndpointURL    string
	EndpointSecret string
}
