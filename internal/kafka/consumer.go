package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	ProcessorGroup = "traceflow-trace-processor"
	ParquetGroup   = "traceflow-parquet-writer"
)

// Consumer owns a manually committed group subscription to the telemetry topic.
type Consumer struct {
	client *kgo.Client
}

func NewConsumer(brokers []string, group string) (*Consumer, error) {
	return newConsumer(brokers, TelemetryTopic, group)
}

func NewParquetConsumer(brokers []string, group string) (*Consumer, error) {
	const maxFetchBuffers = 4 << 20
	return newConsumer(brokers, TelemetryTopic, group,
		kgo.BrokerMaxReadBytes(maxFetchBuffers),
		kgo.MaxDecompressBatchBytes(maxFetchBuffers),
	)
}

// NewTopicConsumer creates an independent, manually committed subscription.
func NewTopicConsumer(brokers []string, topic, group string) (*Consumer, error) {
	return newConsumer(brokers, topic, group)
}

func newConsumer(brokers []string, topic, group string, extra ...kgo.Opt) (*Consumer, error) {
	options := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		kgo.AllowAutoTopicCreation(),
		kgo.ConsumeTopics(topic),
		kgo.ConsumerGroup(group),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.SessionTimeout(10 * time.Second),
		kgo.HeartbeatInterval(2 * time.Second),
		kgo.RebalanceTimeout(45 * time.Second),
		kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()),
		kgo.ConsumeResetOffset(kgo.NoResetOffset()),
		kgo.FetchMaxBytes(2 << 20),
		kgo.FetchMaxPartitionBytes(1 << 20),
		kgo.MaxConcurrentFetches(1),
	}
	client, err := kgo.NewClient(append(options, extra...)...)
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

// CommitBatch commits the highest processed offset for each topic partition.
func (c *Consumer) CommitBatch(ctx context.Context, records []*kgo.Record) error {
	return c.client.CommitRecords(ctx, records...)
}

func (c *Consumer) AllowRebalance() { c.client.AllowRebalance() }

func (c *Consumer) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c.client.AllowRebalance()
	_ = c.client.LeaveGroupContext(ctx)
	c.client.Close()
}
