// Package processor coordinates durable trace processing and Kafka commits.
package processor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/twmb/franz-go/pkg/kgo"

	"traceflow/internal/reliability"
	"traceflow/internal/telemetry"
)

type Consumer interface {
	Poll(context.Context) (*kgo.Record, error)
	Commit(context.Context, *kgo.Record) error
	AllowRebalance()
}

type SpanStore interface {
	SaveSpan(context.Context, telemetry.Envelope, []byte, int32, int64) error
}

type DeadLetterPublisher interface {
	DeadLetter(context.Context, *kgo.Record, string) error
}

// Run handles one source record at a time. An unresolved error stops the
// consumer so that a later offset cannot skip the unresolved record.
func Run(ctx context.Context, consumer Consumer, store SpanStore, dlq DeadLetterPublisher, logger *slog.Logger) error {
	for ctx.Err() == nil {
		record, err := consumer.Poll(ctx)
		if err == nil && record != nil {
			err = process(ctx, consumer, store, dlq, logger, record)
		}
		consumer.AllowRebalance()
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return fmt.Errorf("trace processor stopped with uncommitted work: %w", err)
		}
	}
	return nil
}

func process(ctx context.Context, consumer Consumer, store SpanStore, dlq DeadLetterPublisher, logger *slog.Logger, record *kgo.Record) error {
	logger = logger.With("topic", record.Topic, "partition", record.Partition, "offset", record.Offset)
	retry := func(stage string, operation func(context.Context) error) error {
		err := reliability.Retry(ctx, operation, func(attempt int, err error) {
			logger.Warn("record operation failed, retrying", "stage", stage, "attempt", attempt, "error", err)
		})
		if err != nil {
			return fmt.Errorf("%s: %w", stage, err)
		}
		return nil
	}

	event, invalid := telemetry.Decode(record.Value)
	if invalid == nil && event.SignalType == telemetry.SignalSpan {
		err := retry("PostgreSQL write", func(attemptCtx context.Context) error {
			return store.SaveSpan(attemptCtx, event, record.Value, record.Partition, record.Offset)
		})
		switch {
		case errors.Is(err, reliability.ErrPermanent):
			invalid = err
		case err != nil:
			return err
		}
	}
	if invalid != nil {
		if err := retry("dead-letter publish", func(attemptCtx context.Context) error {
			return dlq.DeadLetter(attemptCtx, record, invalid.Error())
		}); err != nil {
			return err
		}
		logger.Warn("record acknowledged by dead-letter topic", "reason", invalid)
	}
	// Valid logs pass through this group. They remain in Kafka for the
	// independent analytical consumer.
	return retry("offset commit", func(attemptCtx context.Context) error {
		return consumer.Commit(attemptCtx, record)
	})
}
