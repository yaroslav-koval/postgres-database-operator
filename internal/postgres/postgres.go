package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	queryTimeout        = 2 * time.Second
	invalidPasswordCode = "28P01"
	markPrefix          = "postgres-database-operator: "
)

var (
	ErrInvalidURL       = errors.New("connection URL is not valid")
	ErrConnect          = errors.New("could not connect to the postgres server")
	ErrNotOwned         = errors.New("object exists but was not created for this owner")
	ErrPasswordMismatch = errors.New("password does not match the role in postgres")
)

type Client struct {
	conn *pgx.Conn
}

// Connect opens a connection with the admin URL.
// Errors: ErrInvalidURL when the URL cannot be parsed; ErrConnect when the connection fails.
// No other errors are possible.
func Connect(ctx context.Context, adminURL string) (*Client, error) {
	conn, err := connect(ctx, adminURL)
	if err != nil {
		return nil, err
	}

	return &Client{conn: conn}, nil
}

func connect(ctx context.Context, connectionURL string) (*pgx.Conn, error) {
	config, err := pgx.ParseConfig(connectionURL)
	if err != nil {
		return nil, ErrInvalidURL
	}

	ctx, cancel := context.WithTimeout(ctx, queryTimeout)

	defer cancel()

	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrConnect, err)
	}

	return conn, nil
}

func (c *Client) Close() {
	closeConn(c.conn)
}

func closeConn(conn *pgx.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), queryTimeout)

	defer cancel()

	_ = conn.Close(ctx)
}

// ReconcileRole creates the role when it does not exist. It returns true when it created the role.
// Errors: ErrNotOwned when the role exists without the mark of this owner; any other error is a failed query.
func (c *Client) ReconcileRole(ctx context.Context, role, password, owner string) (bool, error) {
	var comment *string

	err := queryRow(ctx, c.conn,
		`SELECT shobj_description(oid, 'pg_authid') FROM pg_roles WHERE rolname = $1`,
		role).Scan(&comment)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return createRole(ctx, c.conn, role, password, markPrefix+owner)
		}

		return false, fmt.Errorf("reconcile role %q: %w", role, err)
	}

	if comment == nil || *comment != markPrefix+owner {
		return false, fmt.Errorf("reconcile role %q: %w", role, ErrNotOwned)
	}

	return false, nil
}

func createRole(ctx context.Context, conn *pgx.Conn, role, password, mark string) (bool, error) {
	err := runDDL(ctx, conn,
		`SELECT format('CREATE ROLE %I WITH LOGIN PASSWORD %L; COMMENT ON ROLE %I IS %L',
		 $1::text, $2::text, $1::text, $3::text)`,
		role, password, mark)
	if err != nil {
		return false, fmt.Errorf("reconcile role %q: %w", role, err)
	}

	return true, nil
}

type DBReconciliationResult struct {
	Created   bool
	MarkAdded bool
}

// ReconcileDatabase creates the database owned by the role when it does not exist.
// Created is true when it created the database.
// MarkAdded is true when the mark was written in this call.
// Errors: ErrNotOwned when the database exists and belongs to another owner; any other error is a failed query.
func (c *Client) ReconcileDatabase(ctx context.Context, database, role, owner string) (DBReconciliationResult, error) {
	result, err := reconcileDatabase(ctx, c.conn, database, role, markPrefix+owner)
	if err != nil {
		return result, fmt.Errorf("reconcile database %q: %w", database, err)
	}

	return result, nil
}

func reconcileDatabase(ctx context.Context, conn *pgx.Conn, database, role, mark string) (DBReconciliationResult, error) {
	var (
		comment *string
		dbOwner string
	)

	err := queryRow(ctx, conn,
		`SELECT shobj_description(d.oid, 'pg_database'), r.rolname
		 FROM pg_database d JOIN pg_roles r ON r.oid = d.datdba
		 WHERE d.datname = $1`,
		database).Scan(&comment, &dbOwner)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return createDatabase(ctx, conn, database, role, mark)
		}

		return DBReconciliationResult{}, err
	}

	if comment != nil && *comment == mark {
		return DBReconciliationResult{}, nil
	}

	if comment == nil && dbOwner == role {
		err = commentOnDatabase(ctx, conn, database, mark)

		return DBReconciliationResult{MarkAdded: err == nil}, err
	}

	return DBReconciliationResult{}, ErrNotOwned
}

func createDatabase(ctx context.Context, conn *pgx.Conn, database, role, mark string) (DBReconciliationResult, error) {
	err := runDDL(ctx, conn,
		`SELECT format('CREATE DATABASE %I OWNER %I', $1::text, $2::text)`,
		database, role)
	if err != nil {
		return DBReconciliationResult{}, err
	}

	err = commentOnDatabase(ctx, conn, database, mark)

	return DBReconciliationResult{Created: true, MarkAdded: err == nil}, err
}

func commentOnDatabase(ctx context.Context, conn *pgx.Conn, database, mark string) error {
	return runDDL(ctx, conn,
		`SELECT format('COMMENT ON DATABASE %I IS %L', $1::text, $2::text)`,
		database, mark)
}

// VerifyLogin opens and closes a connection with the given URL.
// Errors: ErrInvalidURL when the URL cannot be parsed; ErrPasswordMismatch when the server rejects the password;
// ErrConnect for any other failed connection.
func VerifyLogin(ctx context.Context, connectionURL string) error {
	conn, err := connect(ctx, connectionURL)
	if err != nil {
		var pgErr *pgconn.PgError

		if errors.As(err, &pgErr) && pgErr.Code == invalidPasswordCode {
			return fmt.Errorf("verify login: %w", ErrPasswordMismatch)
		}

		return fmt.Errorf("verify login: %w", err)
	}

	closeConn(conn)

	return nil
}

// SameServer reports whether both URLs point to the same single host and port.
// A URL with several hosts is never the same server.
// Errors: ErrInvalidURL when one of the URLs cannot be parsed.
func SameServer(urlA, urlB string) (bool, error) {
	a, err := pgconn.ParseConfig(urlA)
	if err != nil {
		return false, ErrInvalidURL
	}

	b, err := pgconn.ParseConfig(urlB)
	if err != nil {
		return false, ErrInvalidURL
	}

	if !singleHost(a) || !singleHost(b) {
		return false, nil
	}

	return sameHost(a.Host, b.Host) && a.Port == b.Port, nil
}

func singleHost(config *pgconn.Config) bool {
	for _, fallback := range config.Fallbacks {
		if !sameHost(fallback.Host, config.Host) || fallback.Port != config.Port {
			return false
		}
	}

	return true
}

func sameHost(a, b string) bool {
	return strings.EqualFold(strings.TrimSuffix(a, "."), strings.TrimSuffix(b, "."))
}

// CleanupDatabase drops the database and closes its open connections. It returns true when it dropped the database.
// A database that does not exist is not an error.
// Errors: ErrNotOwned when the database belongs to another owner; any other error is a failed query.
func (c *Client) CleanupDatabase(ctx context.Context, database, role, owner string) (bool, error) {
	dropped, err := cleanupDatabase(ctx, c.conn, database, role, markPrefix+owner)
	if err != nil {
		return false, fmt.Errorf("cleanup database %q: %w", database, err)
	}

	return dropped, nil
}

func cleanupDatabase(ctx context.Context, conn *pgx.Conn, database, role, mark string) (bool, error) {
	_, roleOwned, err := findRole(ctx, conn, role, mark)
	if err != nil {
		return false, err
	}

	var (
		comment *string
		dbOwner string
	)

	err = queryRow(ctx, conn,
		`SELECT shobj_description(d.oid, 'pg_database'), r.rolname
		 FROM pg_database d JOIN pg_roles r ON r.oid = d.datdba
		 WHERE d.datname = $1`,
		database).Scan(&comment, &dbOwner)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}

		return false, err
	}

	marked := comment != nil && *comment == mark
	createdWithoutMark := comment == nil && dbOwner == role && roleOwned

	if !marked && !createdWithoutMark {
		return false, ErrNotOwned
	}

	err = runDDL(ctx, conn,
		`SELECT format('DROP DATABASE IF EXISTS %I WITH (FORCE)', $1::text)`,
		database)

	return err == nil, err
}

func findRole(ctx context.Context, conn *pgx.Conn, role, mark string) (exists, owned bool, err error) {
	var comment *string

	err = queryRow(ctx, conn,
		`SELECT shobj_description(oid, 'pg_authid') FROM pg_roles WHERE rolname = $1`,
		role).Scan(&comment)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return false, false, nil
		}

		return false, false, err
	}

	return true, comment != nil && *comment == mark, nil
}

// CleanupRole drops the role. It returns true when it dropped the role.
// A role that does not exist is not an error. A role that still owns a database cannot be dropped.
// Errors: ErrNotOwned when the role has no mark of this owner; any other error is a failed query.
func (c *Client) CleanupRole(ctx context.Context, role, owner string) (bool, error) {
	exists, owned, err := findRole(ctx, c.conn, role, markPrefix+owner)
	if err != nil {
		return false, fmt.Errorf("cleanup role %q: %w", role, err)
	}

	if !exists {
		return false, nil
	}

	if !owned {
		return false, fmt.Errorf("cleanup role %q: %w", role, ErrNotOwned)
	}

	if err = runDDL(ctx, c.conn, `SELECT format('DROP ROLE IF EXISTS %I', $1::text)`, role); err != nil {
		return false, fmt.Errorf("cleanup role %q: %w", role, err)
	}

	return true, nil
}

func runDDL(ctx context.Context, conn *pgx.Conn, formatQuery string, args ...any) error {
	var statement string

	if err := queryRow(ctx, conn, formatQuery, args...).Scan(&statement); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(ctx, queryTimeout)

	defer cancel()

	_, err := conn.Exec(ctx, statement)

	return err
}

func queryRow(ctx context.Context, conn *pgx.Conn, query string, args ...any) pgx.Row {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)

	return &cancelRow{Row: conn.QueryRow(ctx, query, args...), cancel: cancel}
}

type cancelRow struct {
	pgx.Row

	cancel context.CancelFunc
}

func (r *cancelRow) Scan(dest ...any) error {
	defer r.cancel()

	return r.Row.Scan(dest...)
}
