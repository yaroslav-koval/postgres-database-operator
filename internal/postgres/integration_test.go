package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/onsi/gomega"

	"github.com/yaroslav-koval/postgres-database-operator/internal/postgres"
	"github.com/yaroslav-koval/postgres-database-operator/internal/testpostgres"
)

const (
	queryTimeout = 10 * time.Second
	markPrefix   = "postgres-database-operator: "
	rolePassword = "test"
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
