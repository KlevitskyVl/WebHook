package domain

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

type CreateEventParams struct {
	EndpointID     uuid.UUID
	IdempotencyKey string
	EventType      string
	Payload        json.RawMessage
	MaxAttempts    int
}

type RecordDeliveryParams struct {
	EventID       uuid.UUID
	NewStatus     EventStatus
	NextAttemptAt *time.Time
	HTTPStatus    *int
	ResponseBody  *string
	ErrorMessage  *string
	DurationMs    int
}
