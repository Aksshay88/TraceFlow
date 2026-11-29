// Package parquet writes immutable telemetry batches to partitioned Parquet files.
package parquet

import (
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	parquetfile "github.com/parquet-go/parquet-go"
	"golang.org/x/sys/unix"

	"traceflow/internal/storage"
	"traceflow/internal/telemetry"
)

type Row struct {
	EventID        string `parquet:"event_id"`
	SignalType     string `parquet:"signal_type"`
	ServiceName    string `parquet:"service_name"`
	TraceID        string `parquet:"trace_id"`
	SpanID         string `parquet:"span_id"`
	TimeNS         int64  `parquet:"time_ns"`
	DurationNS     int64  `parquet:"duration_ns"`
	Status         string `parquet:"status"`
	Operation      string `parquet:"operation"`
	SeverityNumber int32  `parquet:"severity_number"`
	SeverityText   string `parquet:"severity_text"`
	EnvelopeJSON   string `parquet:"envelope_json"`
}

type Catalog interface {
	BackfillTraceIDs(context.Context, func(string) ([]string, error)) error
	RegisterParquetBatch(context.Context, []string, func([]string) ([]storage.Manifest, error)) error
	RecoverParquetFiles(context.Context, func([]string) error) error
}

type Writer struct {
	root    string
	lock    *os.File
	catalog Catalog
}

// Open takes exclusive ownership of a local filesystem, validates the manifest,
// and removes abandoned files before the Kafka consumer begins polling.
func Open(ctx context.Context, directory string, catalog Catalog) (*Writer, error) {
	if strings.TrimSpace(directory) == "" {
		return nil, errors.New("Parquet directory is required")
	}
	root, err := filepath.Abs(directory)
	if err != nil {
		return nil, err
	}
	root, err = prepareRoot(root)
	if err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(root, ".writer.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("lock Parquet directory: %w", err)
	}
	w := &Writer{root: root, lock: lock, catalog: catalog}
	if err := catalog.RecoverParquetFiles(ctx, func(paths []string) error {
		return w.recover(ctx, paths)
	}); err != nil {
		w.Close()
		return nil, fmt.Errorf("recover Parquet directory: %w", err)
	}
	if err := catalog.BackfillTraceIDs(ctx, func(relative string) ([]string, error) {
		path, err := storage.ResolveParquetPath(root, relative)
		if err != nil {
			return nil, err
		}
		records, err := parquetfile.ReadFile[struct {
			TraceID string `parquet:"trace_id"`
		}](path)
		if err != nil {
			return nil, err
		}
		ids := make([]string, 0, len(records))
		for _, r := range records {
			if r.TraceID != "" && !slices.Contains(ids, r.TraceID) {
				ids = append(ids, r.TraceID)
			}
		}
		return ids, nil
	}); err != nil {
		w.Close()
		return nil, fmt.Errorf("index registered Parquet files: %w", err)
	}
	return w, nil
}

func (w *Writer) Close() error { return w.lock.Close() }

func (w *Writer) recover(ctx context.Context, paths []string) error {
	registered := make(map[string]struct{}, len(paths))
	for _, path := range paths {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := storage.ResolveParquetPath(w.root, path); err != nil {
			return err
		}
		registered[path] = struct{}{}
	}
	return filepath.WalkDir(w.root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		relative, err := filepath.Rel(w.root, path)
		if err != nil {
			return err
		}
		relative = filepath.ToSlash(relative)
		if !storage.IsParquetPath(relative) &&
			!(strings.HasPrefix(entry.Name(), ".pending-") && storage.IsPartition(filepath.ToSlash(filepath.Dir(relative)))) {
			return nil
		}
		if _, exists := registered[relative]; exists {
			return nil
		}
		if err := os.Remove(path); err != nil {
			return err
		}
		return syncDir(filepath.Dir(path))
	})
}

func newRow(raw []byte) (Row, error) {
	event, err := telemetry.Decode(raw)
	if err != nil {
		return Row{}, err
	}
	row := Row{
		EventID: event.EventID, SignalType: event.SignalType, ServiceName: event.ServiceName,
		TraceID: event.TraceID, SpanID: event.SpanID, EnvelopeJSON: string(raw),
	}
	if event.SignalType == telemetry.SignalSpan {
		row.TimeNS = int64(event.StartTimeUnixNano)
		row.DurationNS = int64(event.EndTimeUnixNano - event.StartTimeUnixNano)
		row.Status, row.Operation = event.Status, event.Operation
	} else {
		ns := event.TimeUnixNano
		if ns == 0 {
			ns = event.ObservedTimeUnixNano
		}
		if ns > math.MaxInt64 {
			return Row{}, fmt.Errorf("log timestamp exceeds signed 64-bit nanoseconds")
		}
		row.TimeNS = int64(ns)
		row.SeverityNumber, row.SeverityText = event.SeverityNumber, event.SeverityText
	}
	return row, nil
}

func (w *Writer) append(ctx context.Context, rows []Row) error {
	if len(rows) == 0 {
		return nil
	}
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		ids = append(ids, row.EventID)
	}
	return w.catalog.RegisterParquetBatch(ctx, ids, func(claimed []string) ([]storage.Manifest, error) {
		selected := make(map[string]bool, len(claimed))
		for _, id := range claimed {
			selected[id] = true
		}
		groups := make(map[partitionKey][]Row)
		var order []partitionKey
		for _, row := range rows {
			if !selected[row.EventID] {
				continue
			}
			delete(selected, row.EventID)
			key := partitionKey{row.SignalType, row.ServiceName, time.Unix(0, row.TimeNS).UTC().Format(time.DateOnly)}
			if _, exists := groups[key]; !exists {
				order = append(order, key)
			}
			groups[key] = append(groups[key], row)
		}
		files := make([]storage.Manifest, 0, len(groups))
		for _, key := range order {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			file, err := w.writeFile(key, groups[key])
			if err != nil {
				return nil, err
			}
			files = append(files, file)
		}
		return files, nil
	})
}

type partitionKey struct {
	signal, service, date string
}

func (w *Writer) writeFile(key partitionKey, rows []Row) (storage.Manifest, error) {
	signalDir := "logs"
	if key.signal == telemetry.SignalSpan {
		signalDir = "spans"
	}
	relativeDir := filepath.Join(signalDir, "date="+key.date, "service="+storage.ServiceDirectory(key.service))
	dir := w.root
	for _, component := range strings.Split(relativeDir, string(os.PathSeparator)) {
		dir = filepath.Join(dir, component)
		// Check each component before descending. The local writer owns the tree.
		if err := durableMkdirAll(dir); err != nil {
			return storage.Manifest{}, err
		}
	}
	file, err := os.CreateTemp(dir, ".pending-")
	if err != nil {
		return storage.Manifest{}, err
	}
	defer file.Close()
	defer os.Remove(file.Name())
	if err := file.Chmod(0640); err != nil {
		return storage.Manifest{}, err
	}
	if err := parquetfile.Write(file, rows); err != nil {
		return storage.Manifest{}, fmt.Errorf("write Parquet: %w", err)
	}
	if err := file.Sync(); err != nil {
		return storage.Manifest{}, err
	}
	if err := file.Close(); err != nil {
		return storage.Manifest{}, err
	}
	var nonce [16]byte
	rand.Read(nonce[:])
	name := fmt.Sprintf("part-%x.parquet", nonce)
	if err := os.Rename(file.Name(), filepath.Join(dir, name)); err != nil {
		return storage.Manifest{}, err
	}
	if err := syncDir(dir); err != nil {
		return storage.Manifest{}, err
	}
	first := slices.MinFunc(rows, compareTime)
	last := slices.MaxFunc(rows, compareTime)
	traceIDs := make([]string, 0, len(rows))
	for _, row := range rows {
		if row.TraceID != "" && !slices.Contains(traceIDs, row.TraceID) {
			traceIDs = append(traceIDs, row.TraceID)
		}
	}
	return storage.Manifest{TraceIDs: traceIDs,
		Signal: key.signal, Service: key.service, Date: key.date,
		Path: filepath.ToSlash(filepath.Join(relativeDir, name)), Count: int64(len(rows)),
		MinTimeNS: first.TimeNS, MaxTimeNS: last.TimeNS,
	}, nil
}

func compareTime(a, b Row) int {
	return cmp.Compare(a.TimeNS, b.TimeNS)
}

func prepareRoot(dir string) (string, error) {
	resolved, err := filepath.EvalSymlinks(dir)
	if err == nil {
		return resolved, durableMkdirAll(resolved)
	}
	if !os.IsNotExist(err) || filepath.Dir(dir) == dir {
		return "", err
	}
	parent, err := prepareRoot(filepath.Dir(dir))
	if err != nil {
		return "", err
	}
	resolved = filepath.Join(parent, filepath.Base(dir))
	return resolved, durableMkdirAll(resolved)
}

func durableMkdirAll(dir string) error {
	info, err := os.Lstat(dir)
	if err == nil {
		if !info.IsDir() {
			return fmt.Errorf("Parquet directory %q is not a directory", dir)
		}
		return nil
	}
	if !os.IsNotExist(err) {
		return err
	}
	parent := filepath.Dir(dir)
	if err := durableMkdirAll(parent); err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0750); err != nil {
		return err
	}
	return syncDir(parent)
}

func syncDir(dir string) error {
	file, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer file.Close()
	return file.Sync()
}
