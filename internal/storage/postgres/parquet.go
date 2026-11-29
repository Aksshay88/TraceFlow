package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"

	"traceflow/internal/storage"
)

const parquetCatalogLock int64 = 0x5472616365506172

// RegisterParquetBatch claims event IDs and registers the resulting durable
// files in one transaction. Calling write before commit allows a failed write
// to roll back the claims. Unregistered files are recovered by the writer.
func (s *Store) RegisterParquetBatch(ctx context.Context, ids []string, write func([]string) ([]storage.Manifest, error)) error {
	return s.withParquetCatalog(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			INSERT INTO parquet_events (event_id)
			SELECT DISTINCT id FROM unnest($1::text[]) AS input(id) ORDER BY id
			ON CONFLICT DO NOTHING RETURNING event_id
		`, ids)
		if err != nil {
			return fmt.Errorf("claim Parquet event IDs: %w", err)
		}
		claimed, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return fmt.Errorf("read Parquet event claims: %w", err)
		}
		if len(claimed) == 0 {
			return nil
		}
		files, err := write(claimed)
		if err != nil {
			return err
		}
		var count int64
		for _, file := range files {
			if _, err := tx.Exec(ctx, `
				INSERT INTO parquet_files (id, signal_type, service_name, partition_date, file_path,
				    record_count, min_timestamp_ns, max_timestamp_ns, trace_ids)
				VALUES (gen_random_uuid(), $1, $2, $3::text::date, $4, $5, $6, $7, $8)
			`, file.Signal, file.Service, file.Date, file.Path, file.Count, file.MinTimeNS, file.MaxTimeNS, file.TraceIDs); err != nil {
				return fmt.Errorf("register Parquet file: %w", err)
			}
			count += file.Count
		}
		if count != int64(len(claimed)) {
			return fmt.Errorf("Parquet batch wrote %d records for %d claimed event IDs", count, len(claimed))
		}
		return nil
	})
}

// RecoverParquetFiles holds the same transaction lock as registration. Wait
// for any in-flight commit before deciding that a renamed file is abandoned.
func (s *Store) RecoverParquetFiles(ctx context.Context, recoverFiles func([]string) error) error {
	return s.withParquetCatalog(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, "SELECT file_path FROM parquet_files")
		if err != nil {
			return err
		}
		paths, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		return recoverFiles(paths)
	})
}

func (s *Store) withParquetCatalog(ctx context.Context, fn func(pgx.Tx) error) error {
	return pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", parquetCatalogLock); err != nil {
			return fmt.Errorf("lock Parquet catalog: %w", err)
		}
		return fn(tx)
	})
}

// ParquetPaths returns registered files whose timestamp range overlaps the
// requested half-open window. An empty signal or service matches any value.
func (s *Store) ParquetPaths(ctx context.Context, filter storage.FileFilter) ([]string, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT file_path FROM parquet_files
		WHERE ($1::text = '' OR signal_type = $1)
		  AND ($2::text = '' OR service_name = $2)
		  AND max_timestamp_ns >= $3 AND min_timestamp_ns < $4
		AND ($6::text = '' OR trace_ids IS NULL OR trace_ids @> ARRAY[$6::text])
		ORDER BY file_path LIMIT $5
	`, filter.Signal, filter.Service, filter.StartNS, filter.EndNS, filter.Limit, filter.TraceID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// BackfillTraceIDs upgrades old immutable files in small committed batches.
// Restarts resume at the remaining NULL rows.
func (s *Store) BackfillTraceIDs(ctx context.Context, read func(string) ([]string, error)) error {
	for {
		var paths []string
		err := s.withParquetCatalog(ctx, func(tx pgx.Tx) error {
			rows, err := tx.Query(ctx, "SELECT file_path FROM parquet_files WHERE trace_ids IS NULL ORDER BY file_path LIMIT 32")
			if err != nil {
				return err
			}
			paths, err = pgx.CollectRows(rows, pgx.RowTo[string])
			if err != nil {
				return err
			}
			for _, path := range paths {
				if err := ctx.Err(); err != nil {
					return err
				}
				ids, err := read(path)
				if err != nil {
					return err
				}
				if _, err = tx.Exec(ctx, "UPDATE parquet_files SET trace_ids=$1 WHERE file_path=$2", ids, path); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil || len(paths) == 0 {
			return err
		}
	}
}
