package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	queryTimeout        = 2 * time.Second
	invalidPasswordCode = "28P01"
)

var (
	ErrConnect          = errors.New("could not connect to the postgres server")
	ErrNotOwned         = errors.New("object exists but was not created for this owner")
	ErrPasswordMismatch = errors.New("password does not match the role in postgres")
)

func EnsureRoleAndDatabase(
	ctx context.Context, adminURL, connectionURL, role, password, database, owner string,
) error {
	conn, err := connect(ctx, adminURL)
	if err != nil {
		return err
	}
	defer closeConn(conn)

	mark := "postgres-database-operator: " + owner

	if err = ensureRole(ctx, conn, role, password, mark); err != nil {
		return fmt.Errorf("ensure role %q: %w", role, err)
	}

	if err = ensureDatabase(ctx, conn, database, role, mark); err != nil {
		return fmt.Errorf("ensure database %q: %w", database, err)
	}

	if err = verifyLogin(ctx, connectionURL); err != nil {
		return fmt.Errorf("verify login of role %q: %w", role, err)
	}

	return nil
}

func verifyLogin(ctx context.Context, connectionURL string) error {
	conn, err := connect(ctx, connectionURL)
	if err != nil {
		var pgErr *pgconn.PgError

		if errors.As(err, &pgErr) && pgErr.Code == invalidPasswordCode {
			return ErrPasswordMismatch
		}

		return err
	}

	closeConn(conn)

	return nil
}

func connect(ctx context.Context, connectionURL string) (*pgx.Conn, error) {
	config, err := pgx.ParseConfig(connectionURL)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid URL", ErrConnect)
	}

	ctx, cancel := context.WithTimeout(ctx, queryTimeout)

	defer cancel()

	conn, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrConnect, err)
	}

	return conn, nil
}

func closeConn(conn *pgx.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), queryTimeout)

	defer cancel()

	_ = conn.Close(ctx)
}

func ensureRole(ctx context.Context, conn *pgx.Conn, role, password, mark string) error {
	var comment *string

	err := queryRow(ctx, conn,
		`SELECT shobj_description(oid, 'pg_authid') FROM pg_roles WHERE rolname = $1`,
		role).Scan(&comment)

	if errors.Is(err, pgx.ErrNoRows) {
		return runDDL(ctx, conn,
			`SELECT format('CREATE ROLE %I WITH LOGIN PASSWORD %L; COMMENT ON ROLE %I IS %L',
			 $1::text, $2::text, $1::text, $3::text)`,
			role, password, mark)
	}

	if err != nil {
		return err
	}

	if comment == nil || *comment != mark {
		return ErrNotOwned
	}

	return nil
}

func ensureDatabase(ctx context.Context, conn *pgx.Conn, database, role, mark string) error {
	var (
		comment *string
		dbOwner string
	)

	err := queryRow(ctx, conn,
		`SELECT shobj_description(d.oid, 'pg_database'), r.rolname
		 FROM pg_database d JOIN pg_roles r ON r.oid = d.datdba
		 WHERE d.datname = $1`,
		database).Scan(&comment, &dbOwner)

	if errors.Is(err, pgx.ErrNoRows) {
		if err = runDDL(ctx, conn,
			`SELECT format('CREATE DATABASE %I OWNER %I', $1::text, $2::text)`,
			database, role); err != nil {
			return err
		}

		return commentOnDatabase(ctx, conn, database, mark)
	}

	if err != nil {
		return err
	}

	if comment != nil && *comment == mark {
		return nil
	}

	if comment == nil && dbOwner == role {
		return commentOnDatabase(ctx, conn, database, mark)
	}

	return ErrNotOwned
}

func commentOnDatabase(ctx context.Context, conn *pgx.Conn, database, mark string) error {
	return runDDL(ctx, conn,
		`SELECT format('COMMENT ON DATABASE %I IS %L', $1::text, $2::text)`,
		database, mark)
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
