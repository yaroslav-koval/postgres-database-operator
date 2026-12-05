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
)

func TestReconcileRoleCreatesRole(t *testing.T) {
	t.Parallel()

	g := gomega.NewWithT(t)
	ctx := t.Context()

	client, err := postgres.Connect(ctx, server.AdminURL())
	g.Expect(err).NotTo(gomega.HaveOccurred())

	defer client.Close()

	role := testpostgres.UniqueName("role_created")
	owner := "default/" + role

	created, err := client.ReconcileRole(ctx, role, "test", owner)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(created).To(gomega.BeTrue())
	g.Expect(roleComment(t, role)).To(gomega.Equal(markPrefix + owner))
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
