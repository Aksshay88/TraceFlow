package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"traceflow/internal/kafka"
	"traceflow/internal/processor"
	"traceflow/internal/storage/postgres"
	"traceflow/internal/telemetry"
)

const recoveryStart = int64(1790000000000000123)

func TestProcessorCrashRecovery(t *testing.T) {
	f := newRecoveryFixture(t)
	traceID := randomTraceID()
	rootID := strings.Repeat("01", 8)
	child := spanEnvelope(traceID, strings.Repeat("02", 8), rootID, "child", "ERROR", recoveryStart+1000, recoveryStart+4000)
	first := f.publishTrace(child)

	// Stall the worker after the durable transaction and before the broker commit.
	crashed := f.startChild("commit-pause", first)
	crashed.waitForBoundary(t, f.ctx)
	var rootMissing bool
	var count, failures int
	if err := f.db.QueryRow(f.ctx, "SELECT root_operation IS NULL, span_count, error_count FROM traces WHERE trace_id=$1", traceID).
		Scan(&rootMissing, &count, &failures); err != nil || !rootMissing || count != 1 || failures != 1 {
		t.Fatalf("partial summary before crash: root missing=%t spans=%d errors=%d err=%v", rootMissing, count, failures, err)
	}
	f.assertUncommitted(first)
	crashed.kill()

	// Seeing the same source position at the commit boundary proves it was replayed.
	restarted := f.startChild("commit-probe", first)
	restarted.waitForBoundary(t, f.ctx)
	f.awaitCommit(first)

	f.publishTrace(child) // Identical body at a new Kafka offset.
	root := spanEnvelope(traceID, rootID, "", "root", "OK", recoveryStart, recoveryStart+2000)
	f.publishTrace(root)
	child.Status = "OK"
	child.EndTimeUnixNano += 2000
	child.ResourceAttributes = map[string]any{"sequence": int64(9007199254740993)}
	revised := f.publishTrace(child)
	f.awaitCommit(revised)
	f.assertSummary(traceID, "root", 2, 0, recoveryStart, recoveryStart+6000)
	var storedCount int
	var precision string
	if err := f.db.QueryRow(f.ctx, `
		SELECT count(*), max(resource_attributes->>'sequence') FROM spans WHERE trace_id=$1
	`, traceID).Scan(&storedCount, &precision); err != nil || storedCount != 2 || precision != "9007199254740993" {
		t.Fatalf("stored spans=%d attribute=%q err=%v", storedCount, precision, err)
	}
	restarted.kill()

	bad := f.publish(traceID, []byte("{malformed"))
	pendingDLQ := f.startChild("dlq-pause", bad)
	pendingDLQ.waitForBoundary(t, f.ctx)
	f.assertUncommitted(bad)
	pendingDLQ.kill()

	f.startChild("normal", nil)
	f.awaitCommit(bad)
	f.assertDeadLetter(bad)
	f.assertSummary(traceID, "root", 2, 0, recoveryStart, recoveryStart+6000)
}

func TestProcessorDatabaseRetryRecovery(t *testing.T) {
	f := newRecoveryFixture(t)
	traceID := randomTraceID()
	input := f.publishTrace(spanEnvelope(traceID, strings.Repeat("01", 8), "", "locked-root", "OK", recoveryStart, recoveryStart+1000))

	conn, err := f.db.Acquire(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	lockCtx, cancel := context.WithTimeout(f.ctx, 5*time.Second)
	defer cancel()
	tx, err := conn.Begin(lockCtx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(f.ctx)
	if _, err := tx.Exec(lockCtx, "SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))", traceID); err != nil {
		t.Fatal(err)
	}

	blocked := f.startChild("normal", nil)
	blocked.waitForExit(t, f.ctx)
	logText := blocked.stderr.String()
	if blocked.err == nil || strings.Count(logText, "record operation failed, retrying") != 2 ||
		!strings.Contains(logText, "PostgreSQL write") {
		t.Fatalf("expected a bounded PostgreSQL retry failure, got %v\n%s", blocked.err, logText)
	}
	f.assertUncommitted(input)
	var count int
	if err := f.db.QueryRow(f.ctx, "SELECT count(*) FROM spans WHERE trace_id=$1", traceID).Scan(&count); err != nil || count != 0 {
		t.Fatalf("blocked trace wrote %d spans before durability, err=%v", count, err)
	}

	if err := tx.Rollback(f.ctx); err != nil {
		t.Fatalf("release fault-injection lock: %v", err)
	}
	f.startChild("normal", nil)
	f.awaitCommit(input)
	f.assertSummary(traceID, "locked-root", 1, 0, recoveryStart, recoveryStart+1000)
}

type recoveryFixture struct {
	t      *testing.T
	ctx    context.Context
	client *kgo.Client
	admin  *kadm.Client
	db     *pgxpool.Pool
	group  string
}

func newRecoveryFixture(t *testing.T) *recoveryFixture {
	t.Helper()
	brokers, dsn := os.Getenv("TRACEFLOW_INTEGRATION_BROKER"), os.Getenv("TRACEFLOW_INTEGRATION_POSTGRES")
	if brokers == "" || dsn == "" {
		t.Skip("run make test-recovery with the isolated Kafka and PostgreSQL services running")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 65*time.Second)
	t.Cleanup(cancel)
	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	client, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...), kgo.AllowAutoTopicCreation(),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return &recoveryFixture{t: t, ctx: ctx, client: client, admin: kadm.NewClient(client), db: db,
		group: "traceflow-test-" + rand.Text()}
}

func (f *recoveryFixture) publishTrace(event telemetry.Envelope) *kgo.Record {
	f.t.Helper()
	raw, err := json.Marshal(event)
	if err != nil {
		f.t.Fatal(err)
	}
	return f.publish(event.TraceID, raw)
}

func (f *recoveryFixture) publish(key string, raw []byte) *kgo.Record {
	f.t.Helper()
	record := &kgo.Record{Topic: kafka.TelemetryTopic, Key: []byte(key), Value: raw}
	if err := f.client.ProduceSync(f.ctx, record).FirstErr(); err != nil {
		f.t.Fatalf("publish test record: %v", err)
	}
	return record
}

func (f *recoveryFixture) committed(record *kgo.Record) (int64, error) {
	ctx, cancel := context.WithTimeout(f.ctx, 2*time.Second)
	defer cancel()
	offsets, err := f.admin.FetchOffsets(ctx, f.group)
	if errors.Is(err, kerr.GroupIDNotFound) {
		return -1, nil
	}
	if err != nil {
		return -1, err
	}
	offset, ok := offsets.Lookup(record.Topic, record.Partition)
	if !ok {
		return -1, nil
	}
	return offset.At, offset.Err
}

func (f *recoveryFixture) assertUncommitted(record *kgo.Record) {
	f.t.Helper()
	offset, err := f.committed(record)
	if err != nil || offset > record.Offset {
		f.t.Fatalf("offset advanced before durable completion: committed %d, source %d, err=%v", offset, record.Offset, err)
	}
}

func (f *recoveryFixture) awaitCommit(record *kgo.Record) {
	f.t.Helper()
	waitFor(f.t, f.ctx, func() error {
		offset, err := f.committed(record)
		if err != nil {
			return err
		}
		if offset <= record.Offset {
			return fmt.Errorf("committed %d, waiting for offset after %d", offset, record.Offset)
		}
		return nil
	})
}

func (f *recoveryFixture) assertSummary(traceID, operation string, spans, failures int, start, end int64) {
	f.t.Helper()
	var gotOperation string
	var gotSpans, gotFailures, storedSpans int
	var gotStart, gotEnd int64
	var duration float64
	if err := f.db.QueryRow(f.ctx, `
		SELECT root_operation, span_count, error_count, start_time_ns, end_time_ns, duration_ms,
		    (SELECT count(*) FROM spans WHERE trace_id=$1)
		FROM traces WHERE trace_id=$1
	`, traceID).Scan(&gotOperation, &gotSpans, &gotFailures, &gotStart, &gotEnd, &duration, &storedSpans); err != nil {
		f.t.Fatal(err)
	}
	if gotOperation != operation || gotSpans != spans || storedSpans != spans || gotFailures != failures ||
		gotStart != start || gotEnd != end || duration != float64(end-start)/1e6 {
		f.t.Fatalf("unexpected summary: root=%q spans=%d rows=%d errors=%d start=%d end=%d duration=%g",
			gotOperation, gotSpans, storedSpans, gotFailures, gotStart, gotEnd, duration)
	}
}

func (f *recoveryFixture) assertDeadLetter(source *kgo.Record) {
	f.t.Helper()
	reader, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(os.Getenv("TRACEFLOW_INTEGRATION_BROKER"), ",")...),
		kgo.ConsumeTopics(kafka.DeadLetterTopic), kgo.ConsumeStartOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		f.t.Fatal(err)
	}
	defer reader.Close()
	ctx, cancel := context.WithTimeout(f.ctx, 10*time.Second)
	defer cancel()
	key := sourcePosition(source)
	for {
		fetches := reader.PollRecords(ctx, 32)
		if err := fetches.Err(); err != nil {
			f.t.Fatalf("read DLQ for %s: %v", key, err)
		}
		for _, record := range fetches.Records() {
			if string(record.Key) != source.Topic+":"+key {
				continue
			}
			headers := make(map[string]string)
			for _, header := range record.Headers {
				headers[header.Key] = string(header.Value)
			}
			if !bytes.Equal(record.Value, source.Value) || headers["source_topic"] != source.Topic ||
				headers["source_offset"] != fmt.Sprint(source.Offset) ||
				headers["source_partition"] != fmt.Sprint(source.Partition) ||
				headers["source_key"] != string(source.Key) || !strings.Contains(headers["error"], "invalid telemetry JSON") {
				f.t.Fatalf("DLQ entry lacks original bytes or source metadata: %v", headers)
			}
			return
		}
	}
}

func randomTraceID() string {
	var id [16]byte
	rand.Read(id[:])
	return hex.EncodeToString(id[:])
}

func spanEnvelope(traceID, spanID, parent, operation, code string, start, end int64) telemetry.Envelope {
	return telemetry.Envelope{
		SchemaVersion: telemetry.SchemaVersion, SignalType: telemetry.SignalSpan, ServiceName: "integration",
		TraceID: traceID, SpanID: spanID, EventID: traceID + ":" + spanID,
		Span: &telemetry.Span{ParentSpanID: parent, Operation: operation, Kind: "INTERNAL", Status: code,
			StartTimeUnixNano: uint64(start), EndTimeUnixNano: uint64(end)},
	}
}

func waitFor(t *testing.T, ctx context.Context, check func() error) {
	t.Helper()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		err := check()
		if err == nil {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for integration condition: %v", err)
		case <-ticker.C:
		}
	}
}

type processorChild struct {
	cmd    *exec.Cmd
	done   chan struct{}
	probe  chan error
	stderr bytes.Buffer
	err    error
}

func (f *recoveryFixture) startChild(mode string, target *kgo.Record) *processorChild {
	f.t.Helper()
	return startTestChild(f.t, f.ctx, "TestProcessorChild",
		"TRACEFLOW_TEST_PROCESSOR_CHILD="+mode, "TRACEFLOW_TEST_GROUP="+f.group,
		"TRACEFLOW_TEST_POSITION="+sourcePosition(target))
}

func startTestChild(t *testing.T, ctx context.Context, testName string, env ...string) *processorChild {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	readProbe, writeProbe, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer writeProbe.Close()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^"+testName+"$")
	cmd.Env = append(os.Environ(), env...)
	cmd.ExtraFiles = []*os.File{writeProbe}
	child := &processorChild{cmd: cmd, done: make(chan struct{}), probe: make(chan error, 1)}
	cmd.Stderr = &child.stderr
	cmd.Stdout = &child.stderr
	if err := cmd.Start(); err != nil {
		readProbe.Close()
		t.Fatal(err)
	}
	go func() {
		child.err = cmd.Wait()
		close(child.done)
	}()
	go func() {
		defer readProbe.Close()
		_, err := io.ReadFull(readProbe, make([]byte, 1))
		child.probe <- err
	}()
	t.Cleanup(child.kill)
	return child
}

func (c *processorChild) kill() {
	select {
	case <-c.done:
		return
	default:
		_ = c.cmd.Process.Kill()
		<-c.done
	}
}

func (c *processorChild) waitForBoundary(t *testing.T, ctx context.Context) {
	t.Helper()
	select {
	case err := <-c.probe:
		if err != nil {
			c.waitForExit(t, ctx)
			t.Fatalf("worker exited before the target boundary: %v\n%s", c.err, c.stderr.String())
		}
	case <-ctx.Done():
		c.kill()
		t.Fatalf("worker did not reach the target boundary: %v\n%s", ctx.Err(), c.stderr.String())
	}
}

func (c *processorChild) waitForExit(t *testing.T, ctx context.Context) {
	t.Helper()
	select {
	case <-c.done:
	case <-ctx.Done():
		t.Fatalf("worker did not exit: %v", ctx.Err())
	}
}

func TestProcessorChild(t *testing.T) {
	mode := os.Getenv("TRACEFLOW_TEST_PROCESSOR_CHILD")
	if mode == "" {
		t.Skip("subprocess helper")
	}
	ctx, stop := signal.NotifyContext(t.Context(), syscall.SIGTERM)
	defer stop()
	brokers := strings.Split(os.Getenv("TRACEFLOW_INTEGRATION_BROKER"), ",")
	store, err := postgres.Open(ctx, os.Getenv("TRACEFLOW_INTEGRATION_POSTGRES"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	consumer, err := kafka.NewConsumer(brokers, os.Getenv("TRACEFLOW_TEST_GROUP"))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	producer, err := kafka.NewProducer(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	probe := os.NewFile(3, "crash-boundary")
	defer probe.Close()
	marked := false
	checkpoint := func(at string, record *kgo.Record) error {
		if marked || !strings.HasPrefix(mode, at+"-") || sourcePosition(record) != os.Getenv("TRACEFLOW_TEST_POSITION") {
			return nil
		}
		if _, err := probe.Write([]byte{1}); err != nil {
			return err
		}
		marked = true
		if strings.HasSuffix(mode, "-pause") {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if err := processor.Run(ctx, probeConsumer{Consumer: consumer, checkpoint: checkpoint}, store,
		probeDLQ{Producer: producer, checkpoint: checkpoint}, logger); err != nil {
		t.Fatal(err)
	}
}

type probeConsumer struct {
	*kafka.Consumer
	checkpoint func(string, *kgo.Record) error
}

func (c probeConsumer) Commit(ctx context.Context, record *kgo.Record) error {
	if err := c.checkpoint("commit", record); err != nil {
		return err
	}
	return c.Consumer.Commit(ctx, record)
}

type probeDLQ struct {
	*kafka.Producer
	checkpoint func(string, *kgo.Record) error
}

func (p probeDLQ) DeadLetter(ctx context.Context, record *kgo.Record, reason string) error {
	if err := p.checkpoint("dlq", record); err != nil {
		return err
	}
	return p.Producer.DeadLetter(ctx, record, reason)
}

func sourcePosition(record *kgo.Record) string {
	if record == nil {
		return ""
	}
	return fmt.Sprintf("%d:%d", record.Partition, record.Offset)
}
