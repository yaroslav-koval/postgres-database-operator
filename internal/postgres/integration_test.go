package postgres_test

import (
	"context"
	"errors"
	"net/url"
	"time"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/onsi/ginkgo/v2"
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

var _ = ginkgo.Describe("ReconcileRole", func() {
	ginkgo.It("creates the role and marks it with the owner", func(ctx ginkgo.SpecContext) {
		client := connectAdmin(ctx)
		role := testpostgres.UniqueName("role_created")
		owner := "default/" + role

		created, err := client.ReconcileRole(ctx, role, rolePassword, owner)

		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(created).To(gomega.BeTrue(), "role %q should be created", role)
		gomega.Expect(roleComment(ctx, role)).To(gomega.Equal(markPrefix + owner))
	})

	ginkgo.It("changes nothing on a repeated call", func(ctx ginkgo.SpecContext) {
		client := connectAdmin(ctx)
		role := testpostgres.UniqueName("role_repeated")
		owner := "default/" + role

		_, err := client.ReconcileRole(ctx, role, rolePassword, owner)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		created, err := client.ReconcileRole(ctx, role, rolePassword, owner)

		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(created).To(gomega.BeFalse(), "role %q should not be created again", role)
		gomega.Expect(roleComment(ctx, role)).To(gomega.Equal(markPrefix + owner))
	})

	ginkgo.DescribeTable("refuses a role that is not owned",
		func(ctx ginkgo.SpecContext, createRole func(ctx context.Context, client *postgres.Client, role string)) {
			client := connectAdmin(ctx)
			role := testpostgres.UniqueName("role_not_owned")

			createRole(ctx, client, role)

			created, err := client.ReconcileRole(ctx, role, rolePassword, "default/"+role)

			gomega.Expect(err).To(gomega.MatchError(postgres.ErrNotOwned))
			gomega.Expect(created).To(gomega.BeFalse(), "role %q should not be created", role)
		},
		ginkgo.Entry("role with no mark", createUnmarkedRole),
		ginkgo.Entry("role with the mark of another owner", createRoleOfAnotherOwner),
	)
})

func connectAdmin(ctx context.Context) *postgres.Client {
	client, err := postgres.Connect(ctx, postgresAdminURL)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	ginkgo.DeferCleanup(client.Close)

	return client
}

func roleComment(ctx context.Context, role string) string {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)

	defer cancel()

	conn, err := pgx.Connect(ctx, postgresAdminURL)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	defer func() { _ = conn.Close(ctx) }()

	var comment *string

	err = conn.QueryRow(ctx,
		`SELECT shobj_description(oid, 'pg_authid') FROM pg_roles WHERE rolname = $1`,
		role).Scan(&comment)
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "role %q not found in pg_roles", role)
	gomega.Expect(comment).NotTo(gomega.BeNil(), "role %q has no comment", role)

	return *comment
}

func createUnmarkedRole(ctx context.Context, _ *postgres.Client, role string) {
	execSQL(ctx, "CREATE ROLE "+pgx.Identifier{role}.Sanitize())
}

func createRoleOfAnotherOwner(ctx context.Context, client *postgres.Client, role string) {
	_, err := client.ReconcileRole(ctx, role, rolePassword, "default/another_owner")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

func execSQL(ctx context.Context, statement string) {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)

	defer cancel()

	conn, err := pgx.Connect(ctx, postgresAdminURL)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	defer func() { _ = conn.Close(ctx) }()

	_, err = conn.Exec(ctx, statement)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

var _ = ginkgo.Describe("ReconcileDatabase", func() {
	ginkgo.It("creates the database and marks it with the owner", func(ctx ginkgo.SpecContext) {
		client := connectAdmin(ctx)
		database := testpostgres.UniqueName("db_created")
		owner := "default/" + database

		createOwnedRole(ctx, client, database, owner)

		result, err := client.ReconcileDatabase(ctx, database, database, owner)

		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(result).To(gomega.Equal(postgres.DBReconciliationResult{Created: true, MarkAdded: true}))

		comment, dbOwner := databaseState(ctx, database)

		gomega.Expect(comment).To(gomega.Equal(markPrefix + owner))
		gomega.Expect(dbOwner).To(gomega.Equal(database))
	})

	ginkgo.It("changes nothing on a repeated call", func(ctx ginkgo.SpecContext) {
		client := connectAdmin(ctx)
		database := testpostgres.UniqueName("db_repeated")
		owner := "default/" + database

		createOwnedRole(ctx, client, database, owner)

		_, err := client.ReconcileDatabase(ctx, database, database, owner)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		result, err := client.ReconcileDatabase(ctx, database, database, owner)

		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(result).To(gomega.Equal(postgres.DBReconciliationResult{}))
	})

	ginkgo.It("marks an unmarked database of the role", func(ctx ginkgo.SpecContext) {
		client := connectAdmin(ctx)
		database := testpostgres.UniqueName("db_unmarked")
		owner := "default/" + database

		createOwnedRole(ctx, client, database, owner)
		execSQL(ctx, "CREATE DATABASE "+pgx.Identifier{database}.Sanitize()+" OWNER "+pgx.Identifier{database}.Sanitize())

		result, err := client.ReconcileDatabase(ctx, database, database, owner)

		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(result).To(gomega.Equal(postgres.DBReconciliationResult{MarkAdded: true}))

		comment, _ := databaseState(ctx, database)

		gomega.Expect(comment).To(gomega.Equal(markPrefix + owner))
	})

	ginkgo.DescribeTable("refuses a database that is not owned",
		func(ctx ginkgo.SpecContext, createDatabase func(ctx context.Context, client *postgres.Client, database string)) {
			client := connectAdmin(ctx)
			database := testpostgres.UniqueName("db_not_owned")
			owner := "default/" + database

			createOwnedRole(ctx, client, database, owner)
			createDatabase(ctx, client, database)

			result, err := client.ReconcileDatabase(ctx, database, database, owner)

			gomega.Expect(err).To(gomega.MatchError(postgres.ErrNotOwned))
			gomega.Expect(result).To(gomega.Equal(postgres.DBReconciliationResult{}))
		},
		ginkgo.Entry("database with the mark of another owner", createDatabaseOfAnotherOwner),
		ginkgo.Entry("unmarked database of another role", createUnmarkedDatabaseOfAnotherRole),
	)
})

func createOwnedRole(ctx context.Context, client *postgres.Client, role, owner string) {
	_, err := client.ReconcileRole(ctx, role, rolePassword, owner)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

func databaseState(ctx context.Context, database string) (comment, owner string) {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)

	defer cancel()

	conn, err := pgx.Connect(ctx, postgresAdminURL)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	defer func() { _ = conn.Close(ctx) }()

	var storedComment *string

	err = conn.QueryRow(ctx,
		`SELECT shobj_description(d.oid, 'pg_database'), r.rolname
		 FROM pg_database d JOIN pg_roles r ON r.oid = d.datdba
		 WHERE d.datname = $1`,
		database).Scan(&storedComment, &owner)
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "database %q not found", database)

	if storedComment != nil {
		comment = *storedComment
	}

	return comment, owner
}

func createDatabaseOfAnotherOwner(ctx context.Context, client *postgres.Client, database string) {
	_, err := client.ReconcileDatabase(ctx, database, database, "default/another_owner")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

func createUnmarkedDatabaseOfAnotherRole(ctx context.Context, _ *postgres.Client, database string) {
	anotherRole := pgx.Identifier{testpostgres.UniqueName("another_role")}.Sanitize()

	execSQL(ctx, "CREATE ROLE "+anotherRole)
	execSQL(ctx, "CREATE DATABASE "+pgx.Identifier{database}.Sanitize()+" OWNER "+anotherRole)
}

var _ = ginkgo.Describe("VerifyLogin", ginkgo.Ordered, func() {
	var database string

	ginkgo.BeforeAll(func(ctx ginkgo.SpecContext) {
		database = testpostgres.UniqueName("login")

		client := connectAdmin(ctx)

		createOwnedDatabase(ctx, client, database, "default/"+database)
	})

	ginkgo.DescribeTable("checks the credentials of the role",
		func(ctx ginkgo.SpecContext, connectionURL func(database string) string, wantErr error) {
			err := postgres.VerifyLogin(ctx, connectionURL(database))

			if wantErr != nil {
				gomega.Expect(err).To(gomega.MatchError(wantErr))

				return
			}

			gomega.Expect(err).NotTo(gomega.HaveOccurred())
		},
		ginkgo.Entry("credentials of the created role", func(database string) string {
			return roleURL(database, rolePassword, "")
		}, nil),
		ginkgo.Entry("wrong password", func(database string) string {
			return roleURL(database, "wrong", "")
		}, postgres.ErrPasswordMismatch),
		ginkgo.Entry("closed port", func(database string) string {
			return roleURL(database, rolePassword, closedPort)
		}, postgres.ErrConnect),
		ginkgo.Entry("invalid URL", func(string) string {
			return "postgres://db.local:notaport/app"
		}, postgres.ErrInvalidURL),
	)
})

func createOwnedDatabase(ctx context.Context, client *postgres.Client, database, owner string) {
	createOwnedRole(ctx, client, database, owner)

	_, err := client.ReconcileDatabase(ctx, database, database, owner)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

func roleURL(role, password, host string) string {
	u, err := url.Parse(postgresAdminURL)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	u.User = url.UserPassword(role, password)
	u.Path = "/" + role

	if host != "" {
		u.Host = host
	}

	return u.String()
}

var _ = ginkgo.Describe("CleanupDatabase", func() {
	ginkgo.DescribeTable("drops the database",
		func(ctx ginkgo.SpecContext, createDatabase func(ctx context.Context, client *postgres.Client, database, owner string)) {
			client := connectAdmin(ctx)
			database := testpostgres.UniqueName("db_dropped")
			owner := "default/" + database

			createDatabase(ctx, client, database, owner)

			dropped, err := client.CleanupDatabase(ctx, database, database, owner)

			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(dropped).To(gomega.BeTrue(), "database %q should be dropped", database)
			gomega.Expect(databaseExists(ctx, database)).To(gomega.BeFalse(), "database %q should not exist", database)
		},
		ginkgo.Entry("marked database", createOwnedDatabase),
		ginkgo.Entry("unmarked database of the owned role", createUnmarkedDatabaseOfTheRole),
		ginkgo.Entry("database with an open connection", createDatabaseWithOpenConnection),
	)

	ginkgo.It("reports nothing dropped for a missing database", func(ctx ginkgo.SpecContext) {
		client := connectAdmin(ctx)
		database := testpostgres.UniqueName("db_missing")

		dropped, err := client.CleanupDatabase(ctx, database, database, "default/"+database)

		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(dropped).To(gomega.BeFalse(), "missing database %q cannot be dropped", database)
	})

	ginkgo.DescribeTable("keeps the database that is not owned",
		func(ctx ginkgo.SpecContext, createDatabase func(ctx context.Context, client *postgres.Client, database, owner string)) {
			client := connectAdmin(ctx)
			database := testpostgres.UniqueName("db_kept")
			owner := "default/" + database

			createDatabase(ctx, client, database, owner)

			dropped, err := client.CleanupDatabase(ctx, database, database, owner)

			gomega.Expect(err).To(gomega.MatchError(postgres.ErrNotOwned))
			gomega.Expect(dropped).To(gomega.BeFalse(), "database %q should not be dropped", database)
			gomega.Expect(databaseExists(ctx, database)).To(gomega.BeTrue(), "database %q should still exist", database)
		},
		ginkgo.Entry("database with the mark of another owner", createDatabaseMarkedForAnotherOwner),
		ginkgo.Entry("unmarked database of another role", createUnmarkedDatabaseOfOtherRole),
		ginkgo.Entry("unmarked database of an unmarked role", createUnmarkedDatabaseOfUnmarkedRole),
	)
})

func createUnmarkedDatabaseOfTheRole(ctx context.Context, client *postgres.Client, database, owner string) {
	createOwnedRole(ctx, client, database, owner)
	createDatabaseOutside(ctx, database, database)
}

func createDatabaseOutside(ctx context.Context, database, role string) {
	execSQL(ctx, "CREATE DATABASE "+pgx.Identifier{database}.Sanitize()+" OWNER "+pgx.Identifier{role}.Sanitize())
}

func createDatabaseWithOpenConnection(ctx context.Context, client *postgres.Client, database, owner string) {
	createOwnedDatabase(ctx, client, database, owner)
	openConnection(ctx, roleURL(database, rolePassword, ""))
}

func openConnection(ctx context.Context, connectionURL string) {
	conn, err := pgx.Connect(ctx, connectionURL)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	ginkgo.DeferCleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), queryTimeout)

		defer cancel()

		_ = conn.Close(closeCtx)
	})
}

func databaseExists(ctx context.Context, database string) bool {
	return rowExists(ctx, `SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)`, database)
}

func rowExists(ctx context.Context, query, name string) bool {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)

	defer cancel()

	conn, err := pgx.Connect(ctx, postgresAdminURL)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	defer func() { _ = conn.Close(ctx) }()

	var exists bool

	err = conn.QueryRow(ctx, query, name).Scan(&exists)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	return exists
}

func createDatabaseMarkedForAnotherOwner(ctx context.Context, client *postgres.Client, database, _ string) {
	createOwnedDatabase(ctx, client, database, "default/another_owner")
}

func createUnmarkedDatabaseOfOtherRole(ctx context.Context, client *postgres.Client, database, owner string) {
	anotherRole := testpostgres.UniqueName("another_role")

	createOwnedRole(ctx, client, database, owner)
	execSQL(ctx, "CREATE ROLE "+pgx.Identifier{anotherRole}.Sanitize())
	createDatabaseOutside(ctx, database, anotherRole)
}

func createUnmarkedDatabaseOfUnmarkedRole(ctx context.Context, _ *postgres.Client, database, _ string) {
	execSQL(ctx, "CREATE ROLE "+pgx.Identifier{database}.Sanitize())
	createDatabaseOutside(ctx, database, database)
}

var _ = ginkgo.Describe("CleanupRole", func() {
	ginkgo.It("drops the role", func(ctx ginkgo.SpecContext) {
		client := connectAdmin(ctx)
		role := testpostgres.UniqueName("role_dropped")
		owner := "default/" + role

		createOwnedRole(ctx, client, role, owner)

		dropped, err := client.CleanupRole(ctx, role, owner)

		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(dropped).To(gomega.BeTrue(), "role %q should be dropped", role)
		gomega.Expect(roleExists(ctx, role)).To(gomega.BeFalse(), "role %q should not exist", role)
	})

	ginkgo.It("reports nothing dropped for a missing role", func(ctx ginkgo.SpecContext) {
		client := connectAdmin(ctx)
		role := testpostgres.UniqueName("role_missing")

		dropped, err := client.CleanupRole(ctx, role, "default/"+role)

		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(dropped).To(gomega.BeFalse(), "missing role %q cannot be dropped", role)
	})

	ginkgo.DescribeTable("keeps the role that is not owned",
		func(ctx ginkgo.SpecContext, createRole func(ctx context.Context, client *postgres.Client, role string)) {
			client := connectAdmin(ctx)
			role := testpostgres.UniqueName("role_kept")

			createRole(ctx, client, role)

			dropped, err := client.CleanupRole(ctx, role, "default/"+role)

			gomega.Expect(err).To(gomega.MatchError(postgres.ErrNotOwned))
			gomega.Expect(dropped).To(gomega.BeFalse(), "role %q should not be dropped", role)
			gomega.Expect(roleExists(ctx, role)).To(gomega.BeTrue(), "role %q should still exist", role)
		},
		ginkgo.Entry("role with no mark", createUnmarkedRole),
		ginkgo.Entry("role with the mark of another owner", createRoleOfAnotherOwner),
	)

	ginkgo.It("fails on a role that owns a database", func(ctx ginkgo.SpecContext) {
		client := connectAdmin(ctx)
		role := testpostgres.UniqueName("role_with_db")
		owner := "default/" + role

		createOwnedDatabase(ctx, client, role, owner)

		dropped, err := client.CleanupRole(ctx, role, owner)

		var pgErr *pgconn.PgError

		gomega.Expect(errors.As(err, &pgErr)).To(gomega.BeTrue(), "error is %v", err)
		// DB must be deleted first.
		gomega.Expect(pgErr.Code).To(gomega.Equal(pgerrcode.DependentObjectsStillExist))
		gomega.Expect(dropped).To(gomega.BeFalse(), "role %q should not be dropped", role)
		gomega.Expect(roleExists(ctx, role)).To(gomega.BeTrue(), "role %q should still exist", role)
	})
})

func roleExists(ctx context.Context, role string) bool {
	return rowExists(ctx, `SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)`, role)
}

var _ = ginkgo.Describe("Connect", func() {
	ginkgo.DescribeTable("fails to connect",
		func(ctx ginkgo.SpecContext, adminURL string, wantErr error) {
			client, err := postgres.Connect(ctx, adminURL)

			gomega.Expect(err).To(gomega.MatchError(wantErr))
			gomega.Expect(client).To(gomega.BeNil(), "no client is returned on a failed connect")
		},
		ginkgo.Entry("invalid URL", "postgres://db.local:notaport/postgres", postgres.ErrInvalidURL),
		ginkgo.Entry("closed port", "postgres://admin:test@"+closedPort+"/postgres", postgres.ErrConnect),
	)
})
