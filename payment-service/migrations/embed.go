// Package migrations embeds this service's SQL migration files into the binary,
// so the service can migrate its own database on startup (see pkg/migrate).
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
