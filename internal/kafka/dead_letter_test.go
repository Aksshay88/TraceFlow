package kafka

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestOversizedDeadLetterKeepsProvenance(t *testing.T) {
	source := &kgo.Record{
		Topic: TelemetryTopic, Partition: 1, Offset: 42,
		Key:   bytes.Repeat([]byte("k"), maxSourceKeyBytes+1),
		Value: bytes.Repeat([]byte("v"), maxDeadLetterBytes+1),
	}
	record := deadLetterRecord(source, "oversized")
	headers := make(map[string]string)
	for _, header := range record.Headers {
		headers[header.Key] = string(header.Value)
	}
	digest := sha256.Sum256(source.Value)
	if record.Topic != DeadLetterTopic || string(record.Key) != TelemetryTopic+":1:42" {
		t.Fatalf("unexpected DLQ topic or key: %s %q", record.Topic, record.Key)
	}
	if !bytes.Equal(record.Value, source.Value[:maxDeadLetterBytes]) ||
		headers["payload_size"] != strconv.Itoa(len(source.Value)) ||
		headers["payload_truncated"] != "true" || headers["payload_sha256"] != hex.EncodeToString(digest[:]) ||
		headers["source_key_size"] != strconv.Itoa(len(source.Key)) ||
		headers["source_key"] != string(source.Key[:maxSourceKeyBytes]) || headers["error"] != "oversized" {
		t.Fatal("oversized dead letter lost its provenance")
	}
}
