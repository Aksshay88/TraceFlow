// Package migrations embeds the versioned PostgreSQL schema.
package migrations

import _ "embed"

//go:embed 001_initial.sql
var initial string

//go:embed 002_parquet_events.sql
var parquetEvents string

// All contains the SQL migrations in increasing version order.
var All = []string{initial, parquetEvents, queryIndexes}

//go:embed 003_query_indexes.sql
var queryIndexes string
