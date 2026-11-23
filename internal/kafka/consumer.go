package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const ProcessorGroup = "traceflow-trace-processor"

// Consumer owns a manually committed group subscription to the telemetry topic.
type Consumer struct {
	client *kgo.Client
}

func NewConsumer(brokers []string, group string) (*Consumer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.AllowAutoTopicCreation(),
		kgo.ConsumeTopics(TelemetryTopic),
		kgo.ConsumerGroup(group),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.SessionTimeout(10*time.Second),
		kgo.HeartbeatInterval(2*time.Second),
		kgo.RebalanceTimeout(45*time.Second),
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.FetchMaxBytes(2<<20),
		kgo.FetchMaxPartitionBytes(1<<20),
		kgo.MaxConcurrentFetches(1),
	)
	if err != nil {
		return nil, fmt.Errorf("configure Kafka consumer: %w", err)
	}
	return &Consumer{client: client}, nil
}

// Poll fetches at most one record. Call AllowRebalance after using the result,
// including when Poll reports an error.
func (c *Consumer) Poll(ctx context.Context) (*kgo.Record, error) {
	fetches := c.client.PollRecords(ctx, 1)
	if err := fetches.Err(); err != nil {
		return nil, err
	}
	for _, record := range fetches.Records() {
		return record, nil
	}
	return nil, nil
}

func (c *Consumer) Commit(ctx context.Context, record *kgo.Record) error {
	return c.client.CommitRecords(ctx, record)
}

func (c *Consumer) AllowRebalance() { c.client.AllowRebalance() }

func (c *Consumer) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c.client.AllowRebalance()
	_ = c.client.LeaveGroupContext(ctx)
	c.client.Close()
}
