package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"

	_ "github.com/jackc/pgx/v5/stdlib" // registers "pgx"
)

// pgServer creates and drops one database per run, so a run never shares
// tables with another system or another run, and leaves nothing behind.
// The admin DSN comes from the environment and is never printed.
type pgServer struct{ admin string }

// dsn is the admin DSN with its database replaced by name.
func (p *pgServer) dsn(name string) (string, error) {
	u, err := url.Parse(p.admin)
	if err != nil {
		return "", errors.New("the Postgres DSN does not parse as a URL")
	}
	u.Path = "/" + name
	return u.String(), nil
}

// create makes a database named bench_<what>_<random>.
func (p *pgServer) create(ctx context.Context, what string) (string, error) {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	name := "bench_" + what + "_" + hex.EncodeToString(b[:])
	return name, p.exec(ctx, `CREATE DATABASE "`+name+`"`)
}

// drop removes a database create made, disconnecting any session left on it.
func (p *pgServer) drop(ctx context.Context, name string) error {
	return p.exec(ctx, `DROP DATABASE IF EXISTS "`+name+`" WITH (FORCE)`)
}

func (p *pgServer) exec(ctx context.Context, stmt string) (err error) {
	db, err := sql.Open("pgx", p.admin)
	if err != nil {
		return errors.New("open the admin database failed")
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	if _, err := db.ExecContext(ctx, stmt); err != nil {
		return fmt.Errorf("%s: %w", stmt, err)
	}
	return nil
}

// settings is the server's version and the settings that decide its speed.
func (p *pgServer) settings(ctx context.Context) (_ string, err error) {
	db, err := sql.Open("pgx", p.admin)
	if err != nil {
		return "", errors.New("open the admin database failed")
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	var v string
	err = db.QueryRowContext(ctx, `SELECT current_setting('server_version') || ', ' || string_agg(n || ' ' || current_setting(n), ', ')
		FROM unnest(ARRAY['shared_buffers', 'max_connections', 'synchronous_commit', 'fsync', 'max_wal_size']) n`).Scan(&v)
	return v, err
}
