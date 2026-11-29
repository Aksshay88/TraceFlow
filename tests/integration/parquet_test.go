package integration

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"

	"traceflow/internal/kafka"
	"traceflow/internal/storage"
	"traceflow/internal/storage/duckdb"
	"traceflow/internal/storage/parquet"
	"traceflow/internal/storage/postgres"
	"traceflow/internal/telemetry"
)

func TestParquetIntegration(t *testing.T) {
	f := newParquetFixture(t)
	f.start("normal", "", nil)
	now, traceID := time.Now().UnixNano(), randomTraceID()
	service := "payments-" + strings.ToLower(rand.Text())
	logService := "../inventory/" + strings.ToLower(rand.Text())
	span1 := spanEnvelope(traceID, strings.Repeat("01", 8), "", "charge", "ERROR", now, now+20)
	span2 := spanEnvelope(traceID, strings.Repeat("02", 8), "", "retry", "OK", now+30, now+110)
	span1.ServiceName, span2.ServiceName = service, service
	log := telemetry.Envelope{
		SchemaVersion: telemetry.SchemaVersion, SignalType: telemetry.SignalLog, ServiceName: logService,
		EventID: fmt.Sprintf("log:%x", sha256.Sum256([]byte(traceID))), TraceID: traceID,
		Log: &telemetry.Log{ObservedTimeUnixNano: uint64(now + 100), SeverityNumber: 17, Body: "payment failed"},
	}
	f.publishTrace(span1)
	f.publishTrace(span2)
	f.awaitCommit(f.publishEnvelope(log))

	window := duckdb.Window{StartNS: now, EndNS: now + 200}
	counts, err := f.engine.ErrorsByService(f.ctx, window)
	if err != nil || !slices.Equal(counts, []duckdb.ServiceErrors{{Service: service, Spans: 2, Errors: 1}}) {
		t.Fatalf("error counts = %+v, err=%v", counts, err)
	}
	latency, err := f.engine.LatencyByService(f.ctx, window)
	if err != nil || len(latency) != 1 || latency[0].Service != service ||
		latency[0].Spans != 2 || latency[0].P50NS != 50 || latency[0].P95NS <= 50 || latency[0].P99NS < latency[0].P95NS {
		t.Fatalf("latency = %+v, err=%v", latency, err)
	}
	logs, err := f.engine.TraceLogs(f.ctx, traceID, window, 10)
	if err != nil || len(logs) != 1 || logs[0].ServiceName != logService || logs[0].TimeNS != now+100 ||
		logs[0].SeverityNumber != 17 || !strings.Contains(logs[0].EnvelopeJSON, "payment failed") {
		t.Fatalf("trace logs = %+v, err=%v", logs, err)
	}
	events, err := f.engine.IncidentWindow(f.ctx, window, 10)
	if err != nil || len(events) != 3 || events[0].EventID != span1.EventID || events[1].EventID != span2.EventID || events[2].EventID != log.EventID {
		t.Fatalf("incident timeline = %+v, err=%v", events, err)
	}
	timeline, err := f.engine.ServiceTimeline(f.ctx, logService, window, 1)
	if err != nil || len(timeline) != 1 || timeline[0].EventID != log.EventID {
		t.Fatalf("service timeline = %+v, err=%v", timeline, err)
	}
	exclusive, err := f.engine.TraceLogs(f.ctx, traceID, duckdb.Window{StartNS: now, EndNS: now + 100}, 10)
	if err != nil || len(exclusive) != 0 {
		t.Fatalf("exclusive bound included record: %+v, err=%v", exclusive, err)
	}

	paths := f.paths(logService, window)
	if len(paths) != 1 || !strings.HasPrefix(paths[0], "logs/date="+time.Unix(0, now).UTC().Format(time.DateOnly)+"/service=~") {
		t.Fatalf("unsafe service did not land in its sanitized UTC partition: %v", paths)
	}
	unrelated, err := f.store.ParquetPaths(f.ctx, storage.FileFilter{
		Signal: "log", Service: logService, TraceID: randomTraceID(), StartNS: window.StartNS, EndNS: window.EndNS, Limit: 1,
	})
	if err != nil || len(unrelated) != 0 {
		t.Fatalf("manifest returned unrelated trace files: %v, %v", unrelated, err)
	}
	original := filepath.Join(f.root, paths[0])
	bytes, err := os.ReadFile(original)
	if err != nil {
		t.Fatal(err)
	}
	orphan := filepath.Join(filepath.Dir(original), "part-"+strings.Repeat("f", 32)+".parquet")
	if err := os.WriteFile(orphan, bytes, 0600); err != nil {
		t.Fatal(err)
	}
	logs, err = f.engine.TraceLogs(f.ctx, traceID, window, 10)
	if err != nil || len(logs) != 1 {
		t.Fatalf("unregistered file affected analytics: %+v, err=%v", logs, err)
	}
}

func TestParquetReplayRecovery(t *testing.T) {
	f := newParquetFixture(t)
	now, traceID := time.Now().UnixNano(), randomTraceID()
	service := "parquet-crash-" + strings.ToLower(rand.Text())
	event := spanEnvelope(traceID, strings.Repeat("01", 8), "", "recover", "ERROR", now, now+20)
	event.ServiceName = service
	window := duckdb.Window{StartNS: now, EndNS: now + 200}
	source := f.publishTrace(event)

	preManifest := f.start("before-manifest", event.EventID, nil)
	preManifest.waitForBoundary(t, f.ctx)
	f.assertUncommitted(source)
	if registered := f.paths(service, window); len(registered) != 0 {
		t.Fatalf("uncommitted file visible in manifest: %v", registered)
	}
	lockCtx, cancel := context.WithTimeout(f.ctx, 250*time.Millisecond)
	err := f.store.RecoverParquetFiles(lockCtx, func([]string) error {
		return errors.New("recovery inspected files while a manifest transaction was in flight")
	})
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected recovery to wait on the in-flight manifest transaction, got %v", err)
	}
	glob := filepath.Join(f.root, "spans", "date=*", "service="+service, "*.parquet")
	orphan, err := filepath.Glob(glob)
	if err != nil || len(orphan) != 1 {
		t.Fatalf("expected one renamed file before the manifest commit: %v, %v", orphan, err)
	}
	temp := filepath.Join(filepath.Dir(orphan[0]), ".pending-interrupted")
	if err := os.WriteFile(temp, []byte("unfinished Parquet bytes"), 0600); err != nil {
		t.Fatal(err)
	}
	preManifest.kill()

	postManifest := f.start("before-offset", "", source)
	postManifest.waitForBoundary(t, f.ctx)
	f.assertUncommitted(source)
	for _, path := range []string{orphan[0], temp} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("recovery retained abandoned file %s: %v", path, err)
		}
	}
	paths := f.paths(service, window)
	if len(paths) != 1 {
		t.Fatalf("expected one durable manifest entry, got %v", paths)
	}
	registered := filepath.Join(f.root, paths[0])
	postManifest.kill()

	// The next poll may include both source offsets and the next distinct
	// event in a different batch. Deduplication is independent of batching.
	f.publishTrace(event)
	second := spanEnvelope(traceID, strings.Repeat("02", 8), "", "after restart", "OK", now+30, now+40)
	second.ServiceName = service
	newSource := f.publishTrace(second)
	f.start("normal", "", nil)
	f.awaitCommit(newSource)
	if _, err := os.Stat(registered); err != nil {
		t.Fatalf("committed Parquet file did not survive restart: %v", err)
	}
	counts, err := f.engine.ErrorsByService(f.ctx, window)
	if err != nil || !slices.Equal(counts, []duckdb.ServiceErrors{{Service: service, Spans: 2, Errors: 1}}) {
		t.Fatalf("replay changed analytics: %+v, err=%v", counts, err)
	}
	var events int
	if err := f.db.QueryRow(f.ctx, "SELECT count(*) FROM "+pgx.Identifier{f.schema, "parquet_events"}.Sanitize()+" WHERE event_id=$1", event.EventID).Scan(&events); err != nil || events != 1 {
		t.Fatalf("durable replay checkpoint: rows=%d err=%v", events, err)
	}
}

type parquetFixture struct {
	*recoveryFixture
	store             *postgres.Store
	engine            *duckdb.Engine
	root, dsn, schema string
}

func newParquetFixture(t *testing.T) *parquetFixture {
	t.Helper()
	f := newRecoveryFixture(t)
	schema := "parquet_test_" + strings.ToLower(rand.Text())
	identifier := pgx.Identifier{schema}.Sanitize()
	if _, err := f.db.Exec(f.ctx, "CREATE SCHEMA "+identifier); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := f.db.Exec(ctx, "DROP SCHEMA "+identifier+" CASCADE"); err != nil {
			t.Errorf("clean up test schema: %v", err)
		}
	})
	dsn, err := url.Parse(os.Getenv("TRACEFLOW_INTEGRATION_POSTGRES"))
	if err != nil || dsn == nil || (dsn.Scheme != "postgres" && dsn.Scheme != "postgresql") {
		t.Fatal("Parquet integration requires a PostgreSQL URL")
	}
	params := dsn.Query()
	params.Set("search_path", schema)
	dsn.RawQuery = params.Encode()
	store, err := postgres.Open(f.ctx, dsn.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	if err := store.Migrate(f.ctx); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	engine, err := duckdb.Open(root, store)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	return &parquetFixture{
		recoveryFixture: f, store: store, engine: engine, root: root, dsn: dsn.String(), schema: schema,
	}
}

func (f *parquetFixture) paths(service string, window duckdb.Window) []string {
	f.t.Helper()
	paths, err := f.store.ParquetPaths(f.ctx, storage.FileFilter{Service: service, StartNS: window.StartNS, EndNS: window.EndNS, Limit: 100})
	if err != nil {
		f.t.Fatal(err)
	}
	return paths
}

func (f *parquetFixture) publishEnvelope(event telemetry.Envelope) *kgo.Record {
	f.t.Helper()
	raw, err := json.Marshal(event)
	if err != nil {
		f.t.Fatal(err)
	}
	return f.publish(event.TraceID, raw)
}

func (f *parquetFixture) start(mode, eventID string, target *kgo.Record) *processorChild {
	f.t.Helper()
	return startTestChild(f.t, f.ctx, "TestParquetChild",
		"TRACEFLOW_TEST_PARQUET_CHILD="+mode, "TRACEFLOW_TEST_PARQUET_DSN="+f.dsn,
		"TRACEFLOW_TEST_PARQUET_ROOT="+f.root, "TRACEFLOW_TEST_GROUP="+f.group,
		"TRACEFLOW_TEST_EVENT_ID="+eventID, "TRACEFLOW_TEST_POSITION="+sourcePosition(target))
}

func TestParquetChild(t *testing.T) {
	mode := os.Getenv("TRACEFLOW_TEST_PARQUET_CHILD")
	if mode == "" {
		t.Skip("subprocess helper")
	}
	ctx, stop := signal.NotifyContext(t.Context(), syscall.SIGTERM)
	defer stop()
	store, err := postgres.Open(ctx, os.Getenv("TRACEFLOW_TEST_PARQUET_DSN"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	brokers := strings.Split(os.Getenv("TRACEFLOW_INTEGRATION_BROKER"), ",")
	consumer, err := kafka.NewParquetConsumer(brokers, os.Getenv("TRACEFLOW_TEST_GROUP"))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	producer, err := kafka.NewProducer(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()

	probe := os.NewFile(3, "parquet-crash-boundary")
	defer probe.Close()
	pause := func() error {
		if _, err := probe.Write([]byte{1}); err != nil {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	}
	catalog := parquetProbeCatalog{Store: store}
	if mode == "before-manifest" {
		catalog.target, catalog.pause = os.Getenv("TRACEFLOW_TEST_EVENT_ID"), pause
	}
	writer, err := parquet.Open(ctx, os.Getenv("TRACEFLOW_TEST_PARQUET_ROOT"), catalog)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	checkpoint := parquetProbeConsumer{Consumer: consumer}
	if mode == "before-offset" {
		checkpoint.target, checkpoint.pause = os.Getenv("TRACEFLOW_TEST_POSITION"), pause
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if err := parquet.Run(ctx, checkpoint, writer, producer, logger); err != nil {
		t.Fatal(err)
	}
}

type parquetProbeCatalog struct {
	*postgres.Store
	target string
	pause  func() error
}

func (c parquetProbeCatalog) RegisterParquetBatch(ctx context.Context, ids []string, write func([]string) ([]storage.Manifest, error)) error {
	return c.Store.RegisterParquetBatch(ctx, ids, func(claimed []string) ([]storage.Manifest, error) {
		files, err := write(claimed)
		if err == nil && c.pause != nil && slices.Contains(claimed, c.target) {
			err = c.pause()
		}
		return files, err
	})
}

type parquetProbeConsumer struct {
	*kafka.Consumer
	target string
	pause  func() error
}

func (c parquetProbeConsumer) CommitBatch(ctx context.Context, records []*kgo.Record) error {
	for _, record := range records {
		if c.pause != nil && sourcePosition(record) == c.target {
			return c.pause()
		}
	}
	return c.Consumer.CommitBatch(ctx, records)
}
