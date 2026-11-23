// Package kafka publishes and consumes normalized telemetry.
package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"traceflow/internal/telemetry"
)

const (
	TelemetryTopic = "traceflow.telemetry.v1"
	PublishTimeout = 5 * time.Second
)

// Producer waits for acknowledgments from all in-sync replicas.
type Producer struct {
	client *kgo.Client
}

func NewProducer(brokers []string) (*Producer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.AllowAutoTopicCreation(),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.RecordRetries(3),
		kgo.RecordDeliveryTimeout(PublishTimeout),
		kgo.ProduceRequestTimeout(3*time.Second),
		kgo.MaxBufferedRecords(4096),
		kgo.MaxBufferedBytes(32<<20),
	)
	if err != nil {
		return nil, fmt.Errorf("configure Kafka producer: %w", err)
	}
	return &Producer{client: client}, nil
}

func (p *Producer) Publish(ctx context.Context, records []telemetry.Record) error {
	batch := make([]*kgo.Record, 0, len(records))
	for _, record := range records {
		batch = append(batch, &kgo.Record{
			Topic: TelemetryTopic, Key: []byte(record.Key), Value: record.Value,
		})
	}
	return p.send(ctx, batch)
}

func (p *Producer) send(ctx context.Context, records []*kgo.Record) error {
	// Each submission calls the promise once. Buffer the replies so cancellation
	// cannot block Kafka's promise worker.
	results := make(chan error, len(records))
	for _, record := range records {
		if err := ctx.Err(); err != nil {
			return err
		}
		p.client.TryProduce(ctx, record, func(_ *kgo.Record, err error) {
			results <- err
		})
	}
	for range records {
		select {
		case err := <-results:
			if err != nil {
				return fmt.Errorf("publish telemetry to Kafka: %w", err)
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (p *Producer) Ping(ctx context.Context) error {
	return p.client.Ping(ctx)
}

func (p *Producer) Close() {
	p.client.Close()
}
