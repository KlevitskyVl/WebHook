package worker

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/KlevitskyVl/WebHook/internal/domain"
	"github.com/KlevitskyVl/WebHook/internal/sender"
)

type QueueStore interface {
	ClaimEvents(ctx context.Context, batchSize int, lockTTL time.Duration) ([]domain.ClaimedEvent, error)
	RecordDeliveryResult(ctx context.Context, params domain.RecordDeliveryParams) error
	ReleaseStuckEvents(ctx context.Context) (int64, error)
}

type WebhookSender interface {
	Send(ctx context.Context, event domain.ClaimedEvent) sender.Result
}

type EngineConfig struct {
	WorkerCount       int
	PollInterval      time.Duration
	BatchSize         int
	LockTTL           time.Duration
	ReaperInterval    time.Duration
	HTTPClientTimeout time.Duration
	RetryBaseDelay    time.Duration
	RetryMaxDelay     time.Duration
}

type Engine struct {
	store   QueueStore
	sender  WebhookSender
	backoff Backoff
	cfg     EngineConfig
	logger  *slog.Logger
}

func NewEngine(store QueueStore, s WebhookSender, cfg EngineConfig, logger *slog.Logger) *Engine {
	return &Engine{
		store:   store,
		sender:  s,
		backoff: NewBackoff(cfg.RetryBaseDelay, cfg.RetryMaxDelay),
		cfg:     cfg,
		logger:  logger,
	}
}

// Run запускает поллер, reaper и пул воркеров и блокируется до полного завершения
// всех уже начатых доставок после отмены ctx.
func (e *Engine) Run(ctx context.Context) {
	jobs := make(chan domain.ClaimedEvent, e.cfg.BatchSize)

	var workerWG sync.WaitGroup
	for i := 0; i < e.cfg.WorkerCount; i++ {
		workerWG.Add(1)
		go func(workerID int) {
			defer workerWG.Done()
			e.runWorker(ctx, workerID, jobs)
		}(i + 1)
	}

	var bgWG sync.WaitGroup
	bgWG.Add(2)

	go func() {
		defer bgWG.Done()
		defer close(jobs)
		e.runPoller(ctx, jobs)
	}()

	go func() {
		defer bgWG.Done()
		e.runReaper(ctx)
	}()

	bgWG.Wait()
	workerWG.Wait()
}

func (e *Engine) runPoller(ctx context.Context, jobs chan<- domain.ClaimedEvent) {
	ticker := time.NewTicker(e.cfg.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			events, err := e.store.ClaimEvents(ctx, e.cfg.BatchSize, e.cfg.LockTTL)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				e.logger.Error("poller failed to claim events", slog.Any("error", err))
				continue
			}

			for _, ev := range events {
				select {
				case jobs <- ev:
				case <-ctx.Done():
					return
				}
			}
		}
	}
}

func (e *Engine) runReaper(ctx context.Context) {
	ticker := time.NewTicker(e.cfg.ReaperInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			released, err := e.store.ReleaseStuckEvents(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				e.logger.Error("reaper failed to release stuck events", slog.Any("error", err))
				continue
			}
			if released > 0 {
				e.logger.Warn("reaper released stuck events", slog.Int64("count", released))
			}
		}
	}
}

func (e *Engine) runWorker(ctx context.Context, workerID int, jobs <-chan domain.ClaimedEvent) {
	for ev := range jobs {
		e.processEvent(ctx, workerID, ev)
	}
}

func (e *Engine) processEvent(ctx context.Context, workerID int, ev domain.ClaimedEvent) {
	// Отвязываем отправку и запись результата от отмены корневого ctx, чтобы при Graceful Shutdown
	// уже взятый в работу вебхук успел завершиться и зафиксировать статус в БД.
	sendCtx, sendCancel := context.WithTimeout(context.WithoutCancel(ctx), e.cfg.HTTPClientTimeout+time.Second)
	res := e.sender.Send(sendCtx, ev)
	sendCancel()

	newStatus, nextAttemptAt := classifyOutcome(ev, res, e.backoff, time.Now())

	saveCtx, saveCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	err := e.store.RecordDeliveryResult(saveCtx, domain.RecordDeliveryParams{
		EventID:       ev.ID,
		NewStatus:     newStatus,
		NextAttemptAt: nextAttemptAt,
		HTTPStatus:    res.HTTPStatus,
		ResponseBody:  res.ResponseBody,
		ErrorMessage:  res.ErrorMessage,
		DurationMs:    res.DurationMs,
	})
	saveCancel()

	logAttrs := []any{
		slog.Int("worker_id", workerID),
		slog.String("event_id", ev.ID.String()),
		slog.String("endpoint_id", ev.EndpointID.String()),
		slog.Int("attempt", ev.Attempts+1),
		slog.Int("duration_ms", res.DurationMs),
		slog.String("status", string(newStatus)),
	}
	if res.HTTPStatus != nil {
		logAttrs = append(logAttrs, slog.Int("http_status", *res.HTTPStatus))
	}
	if res.ErrorMessage != nil {
		logAttrs = append(logAttrs, slog.String("delivery_error", *res.ErrorMessage))
	}

	if err != nil {
		logAttrs = append(logAttrs, slog.Any("db_error", err))
		e.logger.Error("failed to record delivery result", logAttrs...)
		return
	}

	e.logger.Info("delivery attempt processed", logAttrs...)
}

func classifyOutcome(ev domain.ClaimedEvent, res sender.Result, backoff Backoff, now time.Time) (domain.EventStatus, *time.Time) {
	if res.HTTPStatus != nil && res.ErrorMessage == nil {
		code := *res.HTTPStatus
		if code >= 200 && code <= 299 {
			return domain.EventStatusDelivered, nil
		}
		// 4xx (кроме 408 Request Timeout и 429 Too Many Requests) — фатальная ошибка клиента.
		if code >= 400 && code <= 499 && code != 408 && code != 429 {
			return domain.EventStatusFailed, nil
		}
	}

	nextAttemptNum := ev.Attempts + 1
	if nextAttemptNum >= ev.MaxAttempts {
		return domain.EventStatusFailed, nil
	}

	nextAt := now.Add(backoff.Next(nextAttemptNum))
	return domain.EventStatusPending, &nextAt
}
