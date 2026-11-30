// Package migrations embeds the versioned PostgreSQL schema.
package migrations

import _ "embed"

//go:embed 001_initial.sql
var initial string

//go:embed 002_parquet_events.sql
var parquetEvents string

// All contains the SQL migrations in increasing version order.
var All = []string{initial, parquetEvents, queryIndexes, investigations, traceFiles, failedSpanWindow}

//go:embed 003_query_indexes.sql
var queryIndexes string

//go:embed 004_investigations.sql
var investigations string

//go:embed 005_parquet_trace_ids.sql
var traceFiles string

//go:embed 006_failed_span_window.sql
var failedSpanWindow string
