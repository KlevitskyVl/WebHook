package worker

import (
	"math/rand/v2"
	"time"
)

type Backoff struct {
	Base      time.Duration
	Max       time.Duration
	RandFloat func() float64 // возвращает значение в [0.0, 1.0); опционально для тестов
}

func NewBackoff(base, maxDelay time.Duration) Backoff {
	return Backoff{
		Base:      base,
		Max:       maxDelay,
		RandFloat: rand.Float64,
	}
}

// Next вычисляет delay = min(base * 2^(attempt-1), max) + jitter (0..20% от delay).
func (b Backoff) Next(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}

	delay := b.Base
	for i := 1; i < attempt; i++ {
		if delay >= b.Max/2 {
			delay = b.Max
			break
		}
		delay *= 2
	}
	if delay > b.Max {
		delay = b.Max
	}

	rf := b.RandFloat
	if rf == nil {
		rf = rand.Float64
	}
	jitter := time.Duration(float64(delay) * 0.2 * rf())
	return delay + jitter
}
