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
	markPrefix          = "postgres-database-operator: "
)

var (
	ErrConnect          = errors.New("could not connect to the postgres server")
	ErrNotOwned         = errors.New("object exists but was not created for this owner")
	ErrPasswordMismatch = errors.New("password does not match the role in postgres")
)

func ReconcileRoleAndDatabase(
	ctx context.Context, adminURL, connectionURL, role, password, database, owner string,
) (bool, error) {
	conn, err := connect(ctx, adminURL)
	if err != nil {
		return false, err
	}
	defer closeConn(conn)

	mark := markPrefix + owner

	roleChanged, err := reconcileRole(ctx, conn, role, password, mark)
	if err != nil {
		return false, fmt.Errorf("reconcile role %q: %w", role, err)
	}

	databaseChanged, err := reconcileDatabase(ctx, conn, database, role, mark)
	if err != nil {
		return roleChanged, fmt.Errorf("reconcile database %q: %w", database, err)
	}

	changed := roleChanged || databaseChanged

	if err = verifyLogin(ctx, connectionURL); err != nil {
		return changed, fmt.Errorf("verify login of role %q: %w", role, err)
	}

	return changed, nil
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

func reconcileRole(ctx context.Context, conn *pgx.Conn, role, password, mark string) (bool, error) {
	var comment *string

	err := queryRow(ctx, conn,
		`SELECT shobj_description(oid, 'pg_authid') FROM pg_roles WHERE rolname = $1`,
		role).Scan(&comment)

	if errors.Is(err, pgx.ErrNoRows) {
		err = runDDL(ctx, conn,
			`SELECT format('CREATE ROLE %I WITH LOGIN PASSWORD %L; COMMENT ON ROLE %I IS %L',
			 $1::text, $2::text, $1::text, $3::text)`,
			role, password, mark)

		return err == nil, err
	}

	if err != nil {
		return false, err
	}

	if comment == nil || *comment != mark {
		return false, ErrNotOwned
	}

	return false, nil
}

func reconcileDatabase(ctx context.Context, conn *pgx.Conn, database, role, mark string) (bool, error) {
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
			return false, err
		}

		return true, commentOnDatabase(ctx, conn, database, mark)
	}

	if err != nil {
		return false, err
	}

	if comment != nil && *comment == mark {
		return false, nil
	}

	if comment == nil && dbOwner == role {
		err = commentOnDatabase(ctx, conn, database, mark)

		return err == nil, err
	}

	return false, ErrNotOwned
}

func commentOnDatabase(ctx context.Context, conn *pgx.Conn, database, mark string) error {
	return runDDL(ctx, conn,
		`SELECT format('COMMENT ON DATABASE %I IS %L', $1::text, $2::text)`,
		database, mark)
}

func CleanupRoleAndDatabase(ctx context.Context, adminURL, role, database, owner string) (bool, error) {
	conn, err := connect(ctx, adminURL)
	if err != nil {
		return false, err
	}
	defer closeConn(conn)

	mark := markPrefix + owner

	roleExists, roleOwned, err := findRole(ctx, conn, role, mark)
	if err != nil {
		return false, fmt.Errorf("cleanup role %q: %w", role, err)
	}

	databaseDropped, databaseErr := cleanupDatabase(ctx, conn, database, role, mark, roleOwned)

	if databaseErr != nil && !errors.Is(databaseErr, ErrNotOwned) {
		return false, fmt.Errorf("cleanup database %q: %w", database, databaseErr)
	}

	roleDropped, roleErr := cleanupRole(ctx, conn, role, roleExists, roleOwned)

	if roleErr != nil && !errors.Is(roleErr, ErrNotOwned) {
		return databaseDropped, fmt.Errorf("cleanup role %q: %w", role, roleErr)
	}

	return databaseDropped || roleDropped, errors.Join(databaseErr, roleErr)
}

func findRole(ctx context.Context, conn *pgx.Conn, role, mark string) (exists, owned bool, err error) {
	var comment *string

	err = queryRow(ctx, conn,
		`SELECT shobj_description(oid, 'pg_authid') FROM pg_roles WHERE rolname = $1`,
		role).Scan(&comment)

	if errors.Is(err, pgx.ErrNoRows) {
		return false, false, nil
	}

	if err != nil {
		return false, false, err
	}

	return true, comment != nil && *comment == mark, nil
}

func cleanupDatabase(
	ctx context.Context, conn *pgx.Conn, database, role, mark string, roleOwned bool,
) (bool, error) {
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
		return false, nil
	}

	if err != nil {
		return false, err
	}

	marked := comment != nil && *comment == mark
	createdWithoutMark := comment == nil && dbOwner == role && roleOwned

	if !marked && !createdWithoutMark {
		return false, fmt.Errorf("database %q: %w", database, ErrNotOwned)
	}

	err = runDDL(ctx, conn,
		`SELECT format('DROP DATABASE IF EXISTS %I WITH (FORCE)', $1::text)`,
		database)

	return err == nil, err
}

func cleanupRole(ctx context.Context, conn *pgx.Conn, role string, exists, owned bool) (bool, error) {
	if !exists {
		return false, nil
	}

	if !owned {
		return false, fmt.Errorf("role %q: %w", role, ErrNotOwned)
	}

	err := runDDL(ctx, conn, `SELECT format('DROP ROLE IF EXISTS %I', $1::text)`, role)

	return err == nil, err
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
