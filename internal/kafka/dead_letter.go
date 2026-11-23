package kafka

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	DeadLetterTopic    = "traceflow.telemetry.dlq.v1"
	maxDeadLetterBytes = 768 << 10
	maxSourceKeyBytes  = 256
)

// DeadLetter publishes the original bytes and provenance. Oversized malformed
// records retain a prefix, the original length, and a digest of the full value.
func (p *Producer) DeadLetter(ctx context.Context, source *kgo.Record, reason string) error {
	return p.send(ctx, []*kgo.Record{deadLetterRecord(source, reason)})
}

func deadLetterRecord(source *kgo.Record, reason string) *kgo.Record {
	sum := sha256.Sum256(source.Value)
	return &kgo.Record{
		Topic: DeadLetterTopic,
		Key:   []byte(fmt.Sprintf("%s:%d:%d", source.Topic, source.Partition, source.Offset)),
		Value: source.Value[:min(len(source.Value), maxDeadLetterBytes)],
		Headers: []kgo.RecordHeader{
			{Key: "source_topic", Value: []byte(source.Topic)},
			{Key: "source_partition", Value: strconv.AppendInt(nil, int64(source.Partition), 10)},
			{Key: "source_offset", Value: strconv.AppendInt(nil, source.Offset, 10)},
			{Key: "source_timestamp", Value: source.Timestamp.UTC().AppendFormat(nil, time.RFC3339Nano)},
			{Key: "source_key", Value: source.Key[:min(len(source.Key), maxSourceKeyBytes)]},
			{Key: "source_key_size", Value: strconv.AppendInt(nil, int64(len(source.Key)), 10)},
			{Key: "payload_size", Value: strconv.AppendInt(nil, int64(len(source.Value)), 10)},
			{Key: "payload_sha256", Value: []byte(hex.EncodeToString(sum[:]))},
			{Key: "payload_truncated", Value: strconv.AppendBool(nil, len(source.Value) > maxDeadLetterBytes)},
			{Key: "error", Value: []byte(reason)},
		},
	}
}
