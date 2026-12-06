package postgres_test

import (
	"context"
	"errors"
	"net/url"
	"testing"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/onsi/gomega"

	"github.com/yaroslav-koval/postgres-database-operator/internal/postgres"
	"github.com/yaroslav-koval/postgres-database-operator/internal/testpostgres"
)

const (
	queryTimeout = 10 * time.Second
	markPrefix   = "postgres-database-operator: "
	rolePassword = "test"
	closedPort   = "127.0.0.1:1"
)

func TestReconcileRoleCreatesRole(t *testing.T) {
	t.Parallel()

	g := gomega.NewWithT(t)
	client := connectAdmin(t)
	role := testpostgres.UniqueName("role_created")
	owner := "default/" + role

	created, err := client.ReconcileRole(t.Context(), role, rolePassword, owner)

	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(created).To(gomega.BeTrue())
	g.Expect(roleComment(t, role)).To(gomega.Equal(markPrefix + owner))
}

func connectAdmin(t *testing.T) *postgres.Client {
	t.Helper()

	client, err := postgres.Connect(t.Context(), server.AdminURL())
	gomega.NewWithT(t).Expect(err).NotTo(gomega.HaveOccurred())

	t.Cleanup(client.Close)

	return client
}

func roleComment(t *testing.T, role string) string {
	t.Helper()

	g := gomega.NewWithT(t)

	ctx, cancel := context.WithTimeout(t.Context(), queryTimeout)

	defer cancel()

	conn, err := pgx.Connect(ctx, server.AdminURL())
	g.Expect(err).NotTo(gomega.HaveOccurred())

	defer func() { _ = conn.Close(ctx) }()

	var comment *string

	err = conn.QueryRow(ctx,
		`SELECT shobj_description(oid, 'pg_authid') FROM pg_roles WHERE rolname = $1`,
		role).Scan(&comment)
	g.Expect(err).NotTo(gomega.HaveOccurred(), "role %q not found in pg_roles", role)
	g.Expect(comment).NotTo(gomega.BeNil(), "role %q has no comment", role)

	return *comment
}

func TestReconcileRoleRepeatedCall(t *testing.T) {
	t.Parallel()

	g := gomega.NewWithT(t)
	client := connectAdmin(t)
	role := testpostgres.UniqueName("role_repeated")
	owner := "default/" + role

	_, err := client.ReconcileRole(t.Context(), role, rolePassword, owner)
	g.Expect(err).NotTo(gomega.HaveOccurred())

	created, err := client.ReconcileRole(t.Context(), role, rolePassword, owner)

	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(created).To(gomega.BeFalse())
	g.Expect(roleComment(t, role)).To(gomega.Equal(markPrefix + owner))
}

func TestReconcileRoleNotOwned(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		createRole func(t *testing.T, client *postgres.Client, role string)
	}{
		{
			name: "role with no mark",
			createRole: func(t *testing.T, _ *postgres.Client, role string) {
				t.Helper()

				execSQL(t, "CREATE ROLE "+pgx.Identifier{role}.Sanitize())
			},
		},
		{
			name: "role with the mark of another owner",
			createRole: func(t *testing.T, client *postgres.Client, role string) {
				t.Helper()

				_, err := client.ReconcileRole(t.Context(), role, rolePassword, "default/another_owner")
				gomega.NewWithT(t).Expect(err).NotTo(gomega.HaveOccurred())
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			g := gomega.NewWithT(t)
			client := connectAdmin(t)
			role := testpostgres.UniqueName("role_not_owned")

			tc.createRole(t, client, role)

			created, err := client.ReconcileRole(t.Context(), role, rolePassword, "default/"+role)

			g.Expect(err).To(gomega.MatchError(postgres.ErrNotOwned))
			g.Expect(created).To(gomega.BeFalse())
		})
	}
}

func execSQL(t *testing.T, statement string) {
	t.Helper()

	g := gomega.NewWithT(t)

	ctx, cancel := context.WithTimeout(t.Context(), queryTimeout)

	defer cancel()

	conn, err := pgx.Connect(ctx, server.AdminURL())
	g.Expect(err).NotTo(gomega.HaveOccurred())

	defer func() { _ = conn.Close(ctx) }()

	_, err = conn.Exec(ctx, statement)
	g.Expect(err).NotTo(gomega.HaveOccurred())
}

func TestReconcileDatabaseCreatesDatabase(t *testing.T) {
	t.Parallel()

	g := gomega.NewWithT(t)
	client := connectAdmin(t)
	database := testpostgres.UniqueName("db_created")
	owner := "default/" + database

	createOwnedRole(t, client, database, owner)

	result, err := client.ReconcileDatabase(t.Context(), database, database, owner)

	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(result).To(gomega.Equal(postgres.DBReconciliationResult{Created: true, MarkAdded: true}))

	comment, dbOwner := databaseState(t, database)

	g.Expect(comment).To(gomega.Equal(markPrefix + owner))
	g.Expect(dbOwner).To(gomega.Equal(database))
}

func createOwnedRole(t *testing.T, client *postgres.Client, role, owner string) {
	t.Helper()

	_, err := client.ReconcileRole(t.Context(), role, rolePassword, owner)
	gomega.NewWithT(t).Expect(err).NotTo(gomega.HaveOccurred())
}

func databaseState(t *testing.T, database string) (comment, owner string) {
	t.Helper()

	g := gomega.NewWithT(t)

	ctx, cancel := context.WithTimeout(t.Context(), queryTimeout)

	defer cancel()

	conn, err := pgx.Connect(ctx, server.AdminURL())
	g.Expect(err).NotTo(gomega.HaveOccurred())

	defer func() { _ = conn.Close(ctx) }()

	var storedComment *string

	err = conn.QueryRow(ctx,
		`SELECT shobj_description(d.oid, 'pg_database'), r.rolname
		 FROM pg_database d JOIN pg_roles r ON r.oid = d.datdba
		 WHERE d.datname = $1`,
		database).Scan(&storedComment, &owner)
	g.Expect(err).NotTo(gomega.HaveOccurred(), "database %q not found", database)

	if storedComment != nil {
		comment = *storedComment
	}

	return comment, owner
}

func TestReconcileDatabaseRepeatedCall(t *testing.T) {
	t.Parallel()

	g := gomega.NewWithT(t)
	client := connectAdmin(t)
	database := testpostgres.UniqueName("db_repeated")
	owner := "default/" + database

	createOwnedRole(t, client, database, owner)

	_, err := client.ReconcileDatabase(t.Context(), database, database, owner)
	g.Expect(err).NotTo(gomega.HaveOccurred())

	result, err := client.ReconcileDatabase(t.Context(), database, database, owner)

	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(result).To(gomega.Equal(postgres.DBReconciliationResult{}))
}

func TestReconcileDatabaseMarksUnmarkedDatabaseOfTheRole(t *testing.T) {
	t.Parallel()

	g := gomega.NewWithT(t)
	client := connectAdmin(t)
	database := testpostgres.UniqueName("db_unmarked")
	owner := "default/" + database

	createOwnedRole(t, client, database, owner)
	execSQL(t, "CREATE DATABASE "+pgx.Identifier{database}.Sanitize()+" OWNER "+pgx.Identifier{database}.Sanitize())

	result, err := client.ReconcileDatabase(t.Context(), database, database, owner)

	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(result).To(gomega.Equal(postgres.DBReconciliationResult{MarkAdded: true}))

	comment, _ := databaseState(t, database)

	g.Expect(comment).To(gomega.Equal(markPrefix + owner))
}

func TestReconcileDatabaseNotOwned(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name           string
		createDatabase func(t *testing.T, client *postgres.Client, database string)
	}{
		{
			name: "database with the mark of another owner",
			createDatabase: func(t *testing.T, client *postgres.Client, database string) {
				t.Helper()

				_, err := client.ReconcileDatabase(t.Context(), database, database, "default/another_owner")
				gomega.NewWithT(t).Expect(err).NotTo(gomega.HaveOccurred())
			},
		},
		{
			name: "unmarked database of another role",
			createDatabase: func(t *testing.T, _ *postgres.Client, database string) {
				t.Helper()

				anotherRole := pgx.Identifier{testpostgres.UniqueName("another_role")}.Sanitize()

				execSQL(t, "CREATE ROLE "+anotherRole)
				execSQL(t, "CREATE DATABASE "+pgx.Identifier{database}.Sanitize()+" OWNER "+anotherRole)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			g := gomega.NewWithT(t)
			client := connectAdmin(t)
			database := testpostgres.UniqueName("db_not_owned")
			owner := "default/" + database

			createOwnedRole(t, client, database, owner)
			tc.createDatabase(t, client, database)

			result, err := client.ReconcileDatabase(t.Context(), database, database, owner)

			g.Expect(err).To(gomega.MatchError(postgres.ErrNotOwned))
			g.Expect(result).To(gomega.Equal(postgres.DBReconciliationResult{}))
		})
	}
}

func TestVerifyLogin(t *testing.T) {
	t.Parallel()

	client := connectAdmin(t)
	database := testpostgres.UniqueName("login")
	owner := "default/" + database

	createOwnedDatabase(t, client, database, owner)

	cases := []struct {
		name          string
		connectionURL string
		wantErr       error
	}{
		{
			name:          "credentials of the created role",
			connectionURL: roleURL(t, database, rolePassword, ""),
		},
		{
			name:          "wrong password",
			connectionURL: roleURL(t, database, "wrong", ""),
			wantErr:       postgres.ErrPasswordMismatch,
		},
		{
			name:          "closed port",
			connectionURL: roleURL(t, database, rolePassword, closedPort),
			wantErr:       postgres.ErrConnect,
		},
		{
			name:          "invalid URL",
			connectionURL: "postgres://db.local:notaport/app",
			wantErr:       postgres.ErrInvalidURL,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			g := gomega.NewWithT(t)

			err := postgres.VerifyLogin(t.Context(), tc.connectionURL)

			if tc.wantErr != nil {
				g.Expect(err).To(gomega.MatchError(tc.wantErr))

				return
			}

			g.Expect(err).NotTo(gomega.HaveOccurred())
		})
	}
}

func createOwnedDatabase(t *testing.T, client *postgres.Client, database, owner string) {
	t.Helper()

	createOwnedRole(t, client, database, owner)

	_, err := client.ReconcileDatabase(t.Context(), database, database, owner)
	gomega.NewWithT(t).Expect(err).NotTo(gomega.HaveOccurred())
}

func roleURL(t *testing.T, role, password, host string) string {
	t.Helper()

	u, err := url.Parse(server.AdminURL())
	gomega.NewWithT(t).Expect(err).NotTo(gomega.HaveOccurred())

	u.User = url.UserPassword(role, password)
	u.Path = "/" + role

	if host != "" {
		u.Host = host
	}

	return u.String()
}

func TestCleanupDatabaseDropsDatabase(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name           string
		createDatabase func(t *testing.T, client *postgres.Client, database, owner string)
	}{
		{
			name:           "marked database",
			createDatabase: createOwnedDatabase,
		},
		{
			name: "unmarked database of the owned role",
			createDatabase: func(t *testing.T, client *postgres.Client, database, owner string) {
				t.Helper()

				createOwnedRole(t, client, database, owner)
				createDatabaseOutside(t, database, database)
			},
		},
		{
			name: "database with an open connection",
			createDatabase: func(t *testing.T, client *postgres.Client, database, owner string) {
				t.Helper()

				createOwnedDatabase(t, client, database, owner)
				openConnection(t, roleURL(t, database, rolePassword, ""))
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			g := gomega.NewWithT(t)
			client := connectAdmin(t)
			database := testpostgres.UniqueName("db_dropped")
			owner := "default/" + database

			tc.createDatabase(t, client, database, owner)

			dropped, err := client.CleanupDatabase(t.Context(), database, database, owner)

			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(dropped).To(gomega.BeTrue())
			g.Expect(databaseExists(t, database)).To(gomega.BeFalse())
		})
	}
}

func createDatabaseOutside(t *testing.T, database, role string) {
	t.Helper()

	execSQL(t, "CREATE DATABASE "+pgx.Identifier{database}.Sanitize()+" OWNER "+pgx.Identifier{role}.Sanitize())
}

func openConnection(t *testing.T, connectionURL string) {
	t.Helper()

	conn, err := pgx.Connect(t.Context(), connectionURL)
	gomega.NewWithT(t).Expect(err).NotTo(gomega.HaveOccurred())

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), queryTimeout)

		defer cancel()

		_ = conn.Close(ctx)
	})
}

func databaseExists(t *testing.T, database string) bool {
	t.Helper()

	return rowExists(t, `SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)`, database)
}

func rowExists(t *testing.T, query, name string) bool {
	t.Helper()

	g := gomega.NewWithT(t)

	ctx, cancel := context.WithTimeout(t.Context(), queryTimeout)

	defer cancel()

	conn, err := pgx.Connect(ctx, server.AdminURL())
	g.Expect(err).NotTo(gomega.HaveOccurred())

	defer func() { _ = conn.Close(ctx) }()

	var exists bool

	err = conn.QueryRow(ctx, query, name).Scan(&exists)
	g.Expect(err).NotTo(gomega.HaveOccurred())

	return exists
}

func TestCleanupDatabaseMissingDatabase(t *testing.T) {
	t.Parallel()

	g := gomega.NewWithT(t)
	client := connectAdmin(t)
	database := testpostgres.UniqueName("db_missing")

	dropped, err := client.CleanupDatabase(t.Context(), database, database, "default/"+database)

	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(dropped).To(gomega.BeFalse())
}

func TestCleanupDatabaseNotOwned(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name           string
		createDatabase func(t *testing.T, client *postgres.Client, database, owner string)
	}{
		{
			name: "database with the mark of another owner",
			createDatabase: func(t *testing.T, client *postgres.Client, database, _ string) {
				t.Helper()

				createOwnedDatabase(t, client, database, "default/another_owner")
			},
		},
		{
			name: "unmarked database of another role",
			createDatabase: func(t *testing.T, client *postgres.Client, database, owner string) {
				t.Helper()

				anotherRole := testpostgres.UniqueName("another_role")

				createOwnedRole(t, client, database, owner)
				execSQL(t, "CREATE ROLE "+pgx.Identifier{anotherRole}.Sanitize())
				createDatabaseOutside(t, database, anotherRole)
			},
		},
		{
			name: "unmarked database of an unmarked role",
			createDatabase: func(t *testing.T, _ *postgres.Client, database, _ string) {
				t.Helper()

				execSQL(t, "CREATE ROLE "+pgx.Identifier{database}.Sanitize())
				createDatabaseOutside(t, database, database)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			g := gomega.NewWithT(t)
			client := connectAdmin(t)
			database := testpostgres.UniqueName("db_kept")
			owner := "default/" + database

			tc.createDatabase(t, client, database, owner)

			dropped, err := client.CleanupDatabase(t.Context(), database, database, owner)

			g.Expect(err).To(gomega.MatchError(postgres.ErrNotOwned))
			g.Expect(dropped).To(gomega.BeFalse())
			g.Expect(databaseExists(t, database)).To(gomega.BeTrue())
		})
	}
}

func TestCleanupRoleDropsRole(t *testing.T) {
	t.Parallel()

	g := gomega.NewWithT(t)
	client := connectAdmin(t)
	role := testpostgres.UniqueName("role_dropped")
	owner := "default/" + role

	createOwnedRole(t, client, role, owner)

	dropped, err := client.CleanupRole(t.Context(), role, owner)

	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(dropped).To(gomega.BeTrue())
	g.Expect(roleExists(t, role)).To(gomega.BeFalse())
}

func roleExists(t *testing.T, role string) bool {
	t.Helper()

	return rowExists(t, `SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)`, role)
}

func TestCleanupRoleMissingRole(t *testing.T) {
	t.Parallel()

	g := gomega.NewWithT(t)
	client := connectAdmin(t)
	role := testpostgres.UniqueName("role_missing")

	dropped, err := client.CleanupRole(t.Context(), role, "default/"+role)

	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(dropped).To(gomega.BeFalse())
}

func TestCleanupRoleNotOwned(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		createRole func(t *testing.T, client *postgres.Client, role string)
	}{
		{
			name: "role with no mark",
			createRole: func(t *testing.T, _ *postgres.Client, role string) {
				t.Helper()

				execSQL(t, "CREATE ROLE "+pgx.Identifier{role}.Sanitize())
			},
		},
		{
			name: "role with the mark of another owner",
			createRole: func(t *testing.T, client *postgres.Client, role string) {
				t.Helper()

				createOwnedRole(t, client, role, "default/another_owner")
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			g := gomega.NewWithT(t)
			client := connectAdmin(t)
			role := testpostgres.UniqueName("role_kept")

			tc.createRole(t, client, role)

			dropped, err := client.CleanupRole(t.Context(), role, "default/"+role)

			g.Expect(err).To(gomega.MatchError(postgres.ErrNotOwned))
			g.Expect(dropped).To(gomega.BeFalse())
			g.Expect(roleExists(t, role)).To(gomega.BeTrue())
		})
	}
}

func TestCleanupRoleThatOwnsDatabase(t *testing.T) {
	t.Parallel()

	g := gomega.NewWithT(t)
	client := connectAdmin(t)
	role := testpostgres.UniqueName("role_with_db")
	owner := "default/" + role

	createOwnedDatabase(t, client, role, owner)

	dropped, err := client.CleanupRole(t.Context(), role, owner)

	var pgErr *pgconn.PgError

	g.Expect(errors.As(err, &pgErr)).To(gomega.BeTrue(), "error is %v", err)
	// DB must be deleted first.
	g.Expect(pgErr.Code).To(gomega.Equal(pgerrcode.DependentObjectsStillExist))
	g.Expect(dropped).To(gomega.BeFalse())
	g.Expect(roleExists(t, role)).To(gomega.BeTrue())
}

func TestConnectFails(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		adminURL string
		wantErr  error
	}{
		{"invalid URL", "postgres://db.local:notaport/postgres", postgres.ErrInvalidURL},
		{"closed port", "postgres://admin:test@" + closedPort + "/postgres", postgres.ErrConnect},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			g := gomega.NewWithT(t)

			client, err := postgres.Connect(t.Context(), tc.adminURL)

			g.Expect(err).To(gomega.MatchError(tc.wantErr))
			g.Expect(client).To(gomega.BeNil())
		})
	}
}
