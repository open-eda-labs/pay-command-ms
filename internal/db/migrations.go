package db

import "embed"

// Migrations do goose, embutidas no binário.
//
//go:embed migrations/*.sql
var Migrations embed.FS
