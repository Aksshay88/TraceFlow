package parquet

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"traceflow/internal/reliability"
	"traceflow/internal/telemetry"
)

const (
	maxBatchRecords = 16
	maxBatchBytes   = maxBatchRecords * telemetry.MaxRecordBytes
	flushInterval   = time.Second
)

type Consumer interface {
	Poll(context.Context) (*kgo.Record, error)
	CommitBatch(context.Context, []*kgo.Record) error
	AllowRebalance()
}

type DeadLetterPublisher interface {
	DeadLetter(context.Context, *kgo.Record, string) error
}

// Run polls batches until cancellation or failure. A failed batch is replayed
// from Kafka rather than committing past it.
func Run(ctx context.Context, consumer Consumer, writer *Writer, dlq DeadLetterPublisher, logger *slog.Logger) error {
	for ctx.Err() == nil {
		batch, err := readBatch(ctx, consumer)
		if err == nil && len(batch) != 0 {
			persistCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
			err = persistBatch(persistCtx, writer, dlq, logger, batch)
			cancel()
			if err == nil {
				err = reliability.Retry(ctx, func(attemptCtx context.Context) error {
					return consumer.CommitBatch(attemptCtx, batch)
				}, func(attempt int, err error) {
					logger.Warn("Parquet offset commit failed, retrying", "attempt", attempt, "error", err)
				})
				if err != nil {
					err = fmt.Errorf("commit Parquet offsets: %w", err)
				}
			}
		}
		consumer.AllowRebalance()
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func readBatch(ctx context.Context, consumer Consumer) ([]*kgo.Record, error) {
	first, err := consumer.Poll(ctx)
	if err != nil || first == nil {
		return nil, err
	}
	records := []*kgo.Record{first}
	bytes := len(first.Value)
	flushCtx, cancel := context.WithTimeout(ctx, flushInterval)
	defer cancel()
	for len(records) < maxBatchRecords && bytes < maxBatchBytes {
		record, err := consumer.Poll(flushCtx)
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			break
		}
		if err != nil {
			return nil, err
		}
		if record == nil {
			break
		}
		records = append(records, record)
		bytes += len(record.Value)
	}
	return records, nil
}

func persistBatch(ctx context.Context, writer *Writer, dlq DeadLetterPublisher, logger *slog.Logger, records []*kgo.Record) error {
	rows := make([]Row, 0, len(records))
	for _, record := range records {
		row, err := newRow(record.Value)
		if err != nil {
			publishCtx, cancel := context.WithTimeout(ctx, reliability.AttemptTimeout)
			publishErr := dlq.DeadLetter(publishCtx, record, err.Error())
			cancel()
			if publishErr != nil {
				return fmt.Errorf("dead letter for Parquet input: %w", publishErr)
			}
			logger.Warn("Parquet input sent to dead letter topic", "topic", record.Topic,
				"partition", record.Partition, "offset", record.Offset, "reason", err)
			continue
		}
		rows = append(rows, row)
	}
	if err := writer.append(ctx, rows); err != nil {
		return fmt.Errorf("persist Parquet batch: %w", err)
	}
	return nil
}
