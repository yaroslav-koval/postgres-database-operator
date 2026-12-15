package controller_test

import (
	"github.com/jackc/pgx/v5"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
	"github.com/yaroslav-koval/postgres-database-operator/internal/testpostgres"
)

const changedPassword = "changed-outside-the-operator"

var _ = ginkgo.Describe("PostgresDatabase role, database and login", func() {
	var namespace string

	ginkgo.BeforeEach(func(ctx ginkgo.SpecContext) {
		namespace = createNamespace(ctx)
	})

	ginkgo.It("creates the role and the database and lets the role log in", func(ctx ginkgo.SpecContext) {
		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("provision"))

		expectReady(ctx, pgdb)

		connectionSecret := getConnectionSecret(ctx, pgdb)

		expectLoggedInAs(ctx, string(connectionSecret.Data[secretKeyURL]), pgdb.Spec.Database)

		expectEvent(ctx, pgdb, corev1.EventTypeNormal, dbv1alpha1.EventReasonRoleCreated)
		expectEvent(ctx, pgdb, corev1.EventTypeNormal, dbv1alpha1.EventReasonDatabaseCreated)
	})

	ginkgo.It("creates the role and the database only once on a second reconcile", func(ctx ginkgo.SpecContext) {
		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("provision"))

		ready := expectReady(ctx, pgdb)

		expectEvent(ctx, pgdb, corev1.EventTypeNormal, dbv1alpha1.EventReasonRoleCreated)
		expectEvent(ctx, pgdb, corev1.EventTypeNormal, dbv1alpha1.EventReasonDatabaseCreated)

		triggerReconcile(ctx, ready)

		expectReconciledGeneration(ctx, pgdb)

		connectionSecret := getConnectionSecret(ctx, pgdb)

		expectLoggedInAs(ctx, string(connectionSecret.Data[secretKeyURL]), pgdb.Spec.Database)

		roleEvents := eventsOfType(ctx, gomega.Default, pgdb, corev1.EventTypeNormal, dbv1alpha1.EventReasonRoleCreated)
		databaseEvents := eventsOfType(ctx, gomega.Default, pgdb, corev1.EventTypeNormal,
			dbv1alpha1.EventReasonDatabaseCreated)

		gomega.Expect(roleEvents).To(gomega.HaveLen(1))
		gomega.Expect(databaseEvents).To(gomega.HaveLen(1))
	})

	ginkgo.It("reports a failed connection to Postgres", func(ctx ginkgo.SpecContext) {
		database := testpostgres.UniqueName("conn_failed")

		pgdb := createPostgresDatabase(ctx, namespace, withClosedPort(postgresAdminURL), database)

		expectNotReady(ctx, pgdb, dbv1alpha1.ReasonPostgresConnection)
		expectEvent(ctx, pgdb, corev1.EventTypeWarning, dbv1alpha1.EventReasonPostgresConnectionFailed)
		expectNoConnectionSecret(ctx, pgdb)
	})

	ginkgo.It("reports a role that exists and is not owned by the object", func(ctx ginkgo.SpecContext) {
		database := testpostgres.UniqueName("role_foreign")

		execAdminSQL(ctx, "CREATE ROLE "+pgx.Identifier{database}.Sanitize())

		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, database)

		expectNotReady(ctx, pgdb, dbv1alpha1.ReasonIncorrectResource)
		expectEvent(ctx, pgdb, corev1.EventTypeWarning, dbv1alpha1.EventReasonAnotherRoleOwner)
	})

	ginkgo.It("reports a database that exists and is not owned by the object", func(ctx ginkgo.SpecContext) {
		database := testpostgres.UniqueName("db_foreign")

		execAdminSQL(ctx, "CREATE DATABASE "+pgx.Identifier{database}.Sanitize())

		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, database)

		expectNotReady(ctx, pgdb, dbv1alpha1.ReasonIncorrectResource)
		expectEvent(ctx, pgdb, corev1.EventTypeWarning, dbv1alpha1.EventReasonAnotherDatabaseOwner)
	})

	ginkgo.It("reports a role password that was changed outside the operator", func(ctx ginkgo.SpecContext) {
		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("pwd_changed"))

		ready := expectReady(ctx, pgdb)

		execAdminSQL(ctx, "ALTER ROLE "+pgx.Identifier{pgdb.Spec.Database}.Sanitize()+" PASSWORD '"+changedPassword+"'")

		triggerReconcile(ctx, ready)

		expectNotReady(ctx, pgdb, dbv1alpha1.ReasonIncorrectResource)
		expectEvent(ctx, pgdb, corev1.EventTypeWarning, dbv1alpha1.EventReasonPasswordMismatch)
	})
})
