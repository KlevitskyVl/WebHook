package httpapi

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/KlevitskyVl/WebHook/internal/domain"
)

type Store interface {
	CreateEndpoint(ctx context.Context, targetURL, secret string) (domain.Endpoint, error)
	UpdateEndpointStatus(ctx context.Context, id uuid.UUID, isActive bool) (domain.Endpoint, error)
	CreateEvent(ctx context.Context, params domain.CreateEventParams) (domain.Event, bool, error)
	GetEventWithAttempts(ctx context.Context, id uuid.UUID) (domain.EventWithAttempts, error)
	RetryEvent(ctx context.Context, id uuid.UUID) (domain.Event, error)
	Ping(ctx context.Context) error
}

type Handler struct {
	store  Store
	logger *slog.Logger
}

func NewRouter(store Store, logger *slog.Logger) http.Handler {
	h := &Handler{
		store:  store,
		logger: logger,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /endpoints", h.createEndpoint)
	mux.HandleFunc("PATCH /endpoints/{id}", h.updateEndpointStatus)
	mux.HandleFunc("POST /events", h.createEvent)
	mux.HandleFunc("GET /events/{id}", h.getEvent)
	mux.HandleFunc("POST /events/{id}/retry", h.retryEvent)
	mux.HandleFunc("GET /healthz", h.healthz)

	var handler http.Handler = mux
	handler = LoggingMiddleware(logger)(handler)
	handler = RecoverMiddleware(logger)(handler)
	return handler
}

type createEndpointRequest struct {
	URL string `json:"url"`
}

type createEndpointResponse struct {
	ID        uuid.UUID `json:"id"`
	URL       string    `json:"url"`
	Secret    string    `json:"secret"`
	IsActive  bool      `json:"is_active"`
	CreatedAt time.Time `json:"created_at"`
}

func (h *Handler) createEndpoint(w http.ResponseWriter, r *http.Request) {
	var req createEndpointRequest
	if err := decodeJSON(w, r, &req); err != nil {
		handleDecodeError(w, err)
		return
	}

	rawURL := strings.TrimSpace(req.URL)
	if err := validateEndpointURL(rawURL); err != nil {
		writeError(w, http.StatusBadRequest, "validation_error", err.Error())
		return
	}

	secret, err := generateSecret()
	if err != nil {
		h.logger.Error("failed to generate endpoint secret", slog.Any("error", err))
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to generate secret")
		return
	}

	ep, err := h.store.CreateEndpoint(r.Context(), rawURL, secret)
	if err != nil {
		h.logger.Error("failed to create endpoint", slog.Any("error", err))
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to create endpoint")
		return
	}

	writeJSON(w, http.StatusCreated, createEndpointResponse{
		ID:        ep.ID,
		URL:       ep.URL,
		Secret:    ep.Secret,
		IsActive:  ep.IsActive,
		CreatedAt: ep.CreatedAt,
	})
}

type updateEndpointRequest struct {
	IsActive *bool `json:"is_active"`
}

func (h *Handler) updateEndpointStatus(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "validation_error", "invalid endpoint id")
		return
	}

	var req updateEndpointRequest
	if err := decodeJSON(w, r, &req); err != nil {
		handleDecodeError(w, err)
		return
	}
	if req.IsActive == nil {
		writeError(w, http.StatusBadRequest, "validation_error", "is_active is required")
		return
	}

	ep, err := h.store.UpdateEndpointStatus(r.Context(), id, *req.IsActive)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "endpoint not found")
			return
		}
		h.logger.Error("failed to update endpoint status", slog.Any("error", err))
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to update endpoint")
		return
	}

	writeJSON(w, http.StatusOK, ep)
}

type createEventRequest struct {
	EndpointID     string          `json:"endpoint_id"`
	IdempotencyKey string          `json:"idempotency_key"`
	EventType      string          `json:"event_type"`
	Payload        json.RawMessage `json:"payload"`
	MaxAttempts    *int            `json:"max_attempts"`
}

type eventSummaryResponse struct {
	ID             uuid.UUID          `json:"id"`
	EndpointID     uuid.UUID          `json:"endpoint_id"`
	IdempotencyKey string             `json:"idempotency_key"`
	EventType      string             `json:"event_type"`
	Status         domain.EventStatus `json:"status"`
	Attempts       int                `json:"attempts"`
	MaxAttempts    int                `json:"max_attempts"`
	CreatedAt      time.Time          `json:"created_at"`
}

func toEventSummary(ev domain.Event) eventSummaryResponse {
	return eventSummaryResponse{
		ID:             ev.ID,
		EndpointID:     ev.EndpointID,
		IdempotencyKey: ev.IdempotencyKey,
		EventType:      ev.EventType,
		Status:         ev.Status,
		Attempts:       ev.Attempts,
		MaxAttempts:    ev.MaxAttempts,
		CreatedAt:      ev.CreatedAt,
	}
}

func (h *Handler) createEvent(w http.ResponseWriter, r *http.Request) {
	var req createEventRequest
	if err := decodeJSON(w, r, &req); err != nil {
		handleDecodeError(w, err)
		return
	}

	params, err := validateCreateEventRequest(req)
	if err != nil {
		writeError(w, http.StatusBadRequest, "validation_error", err.Error())
		return
	}

	ev, created, err := h.store.CreateEvent(r.Context(), params)
	if err != nil {
		if errors.Is(err, domain.ErrEndpointNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "endpoint not found")
			return
		}
		h.logger.Error("failed to create event", slog.Any("error", err))
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to enqueue event")
		return
	}

	status := http.StatusOK
	if created {
		status = http.StatusAccepted
	}
	writeJSON(w, status, toEventSummary(ev))
}

func (h *Handler) getEvent(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "validation_error", "invalid event id")
		return
	}

	ev, err := h.store.GetEventWithAttempts(r.Context(), id)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			writeError(w, http.StatusNotFound, "not_found", "event not found")
			return
		}
		h.logger.Error("failed to get event", slog.Any("error", err))
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to fetch event")
		return
	}

	writeJSON(w, http.StatusOK, ev)
}

func (h *Handler) retryEvent(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "validation_error", "invalid event id")
		return
	}

	ev, err := h.store.RetryEvent(r.Context(), id)
	if err != nil {
		switch {
		case errors.Is(err, domain.ErrNotFound):
			writeError(w, http.StatusNotFound, "not_found", "event not found")
		case errors.Is(err, domain.ErrEventNotFailed):
			writeError(w, http.StatusConflict, "conflict", "only failed events can be retried")
		default:
			h.logger.Error("failed to retry event", slog.Any("error", err))
			writeError(w, http.StatusInternalServerError, "internal_error", "failed to retry event")
		}
		return
	}

	writeJSON(w, http.StatusAccepted, toEventSummary(ev))
}

func (h *Handler) healthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()

	if err := h.store.Ping(ctx); err != nil {
		h.logger.Warn("healthcheck failed", slog.Any("error", err))
		writeError(w, http.StatusServiceUnavailable, "unavailable", "database unavailable")
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func validateEndpointURL(raw string) error {
	if raw == "" {
		return errors.New("url is required")
	}
	u, err := url.ParseRequestURI(raw)
	if err != nil {
		return errors.New("url must be a valid URI")
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return errors.New("url must use http or https scheme")
	}
	if u.Host == "" {
		return errors.New("url must have a non-empty host")
	}
	return nil
}

func validateCreateEventRequest(req createEventRequest) (domain.CreateEventParams, error) {
	endpointID, err := uuid.Parse(strings.TrimSpace(req.EndpointID))
	if err != nil {
		return domain.CreateEventParams{}, errors.New("endpoint_id must be a valid UUID")
	}

	key := strings.TrimSpace(req.IdempotencyKey)
	if key == "" || len(key) > 255 {
		return domain.CreateEventParams{}, errors.New("idempotency_key must be between 1 and 255 characters")
	}

	eventType := strings.TrimSpace(req.EventType)
	if eventType == "" || len(eventType) > 128 {
		return domain.CreateEventParams{}, errors.New("event_type must be between 1 and 128 characters")
	}

	trimmedPayload := bytes.TrimSpace(req.Payload)
	if len(trimmedPayload) == 0 || trimmedPayload[0] != '{' || !json.Valid(trimmedPayload) {
		return domain.CreateEventParams{}, errors.New("payload must be a valid JSON object")
	}

	maxAttempts := 5
	if req.MaxAttempts != nil {
		if *req.MaxAttempts < 1 || *req.MaxAttempts > 20 {
			return domain.CreateEventParams{}, errors.New("max_attempts must be between 1 and 20")
		}
		maxAttempts = *req.MaxAttempts
	}

	return domain.CreateEventParams{
		EndpointID:     endpointID,
		IdempotencyKey: key,
		EventType:      eventType,
		Payload:        trimmedPayload,
		MaxAttempts:    maxAttempts,
	}, nil
}

func generateSecret() (string, error) {
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("read crypto/rand: %w", err)
	}
	return "whsec_" + hex.EncodeToString(raw[:]), nil
}
