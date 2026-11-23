// Package reliability provides bounded, context-aware processing retries.
package reliability

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

const (
	MaxAttempts    = 3
	AttemptTimeout = 3 * time.Second
	baseDelay      = 100 * time.Millisecond
)

var ErrPermanent = errors.New("permanent record failure")

// Retry runs a bounded operation with jittered exponential delays between attempts.
func Retry(ctx context.Context, operation func(context.Context) error, onRetry func(int, error)) error {
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		attemptCtx, cancel := context.WithTimeout(ctx, AttemptTimeout)
		err := operation(attemptCtx)
		cancel()
		if err == nil || errors.Is(err, ErrPermanent) || attempt == MaxAttempts {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		onRetry(attempt, err)
		delay := baseDelay << (attempt - 1)
		timer := time.NewTimer(delay/2 + rand.N(delay))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
