package sender

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/KlevitskyVl/WebHook/internal/domain"
)

const (
	MaxResponseBodyBytes = 1024
	userAgent            = "WebhookDispatcher/1.0"
)

type Result struct {
	HTTPStatus   *int
	ResponseBody *string
	ErrorMessage *string
	DurationMs   int
}

type Sender struct {
	client *http.Client
	now    func() time.Time
}

func New(timeout time.Duration) *Sender {
	transport := &http.Transport{
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 20,
		IdleConnTimeout:     90 * time.Second,
	}

	client := &http.Client{
		Timeout:   timeout,
		Transport: transport,
		// Отключаем автоматические редиректы, чтобы фиксировать точный статус получателя
		// и исключить SSRF через цепочки 3xx-перенаправлений.
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	return &Sender{
		client: client,
		now:    time.Now,
	}
}

func (s *Sender) Send(ctx context.Context, event domain.ClaimedEvent) Result {
	start := time.Now()
	ts := s.now().Unix()
	signature := Sign(event.EndpointSecret, ts, event.Payload)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, event.EndpointURL, bytes.NewReader(event.Payload))
	if err != nil {
		errMsg := err.Error()
		return Result{
			ErrorMessage: &errMsg,
			DurationMs:   int(time.Since(start).Milliseconds()),
		}
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set("X-Webhook-ID", event.ID.String())
	req.Header.Set("X-Webhook-Event", event.EventType)
	req.Header.Set("X-Webhook-Timestamp", strconv.FormatInt(ts, 10))
	req.Header.Set("X-Webhook-Signature", signature)

	resp, err := s.client.Do(req)
	durationMs := int(time.Since(start).Milliseconds())
	if err != nil {
		errMsg := err.Error()
		return Result{
			ErrorMessage: &errMsg,
			DurationMs:   durationMs,
		}
	}
	defer resp.Body.Close()

	bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, MaxResponseBodyBytes))
	statusCode := resp.StatusCode
	bodyStr := string(bodyBytes)

	res := Result{
		HTTPStatus:   &statusCode,
		ResponseBody: &bodyStr,
		DurationMs:   durationMs,
	}
	if readErr != nil {
		errMsg := readErr.Error()
		res.ErrorMessage = &errMsg
	}

	return res
}
