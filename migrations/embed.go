// Package migrations embeds the versioned PostgreSQL schema.
package migrations

import _ "embed"

// Initial is migration 1.
//
//go:embed 001_initial.sql
var Initial string
