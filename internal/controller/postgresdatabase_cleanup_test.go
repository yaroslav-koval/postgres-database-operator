package controller_test

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
	"github.com/yaroslav-koval/postgres-database-operator/internal/testpostgres"
)

var _ = ginkgo.Describe("PostgresDatabase finalizer and deletion", func() {
	var namespace string

	ginkgo.BeforeEach(func(ctx ginkgo.SpecContext) {
		namespace = createNamespace(ctx)
	})

	ginkgo.It("adds the finalizer to a new object", func(ctx ginkgo.SpecContext) {
		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("finalizer"))

		gomega.Eventually(ctx, func(g gomega.Gomega) {
			got := getPostgresDatabase(ctx, g, pgdb)

			g.Expect(controllerutil.ContainsFinalizer(got, dbv1alpha1.APIGroup+"/finalizer")).To(gomega.BeTrue())
		}).Should(gomega.Succeed())
	})

	ginkgo.It("drops the role and the database when the deletion policy is Delete", func(ctx ginkgo.SpecContext) {
		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("del"))

		expectReady(ctx, pgdb)

		deletePostgresDatabase(ctx, pgdb)

		expectGone(ctx, pgdb)

		gomega.Expect(roleExists(ctx, pgdb.Spec.Database)).To(gomega.BeFalse())
		gomega.Expect(databaseExists(ctx, pgdb.Spec.Database)).To(gomega.BeFalse())

		expectCleanupEvent(ctx, pgdb, corev1.EventTypeNormal, dbv1alpha1.EventReasonDatabaseDropped)
		expectCleanupEvent(ctx, pgdb, corev1.EventTypeNormal, dbv1alpha1.EventReasonRoleDropped)
	})

	ginkgo.It("keeps the role, the database and the connection Secret when the deletion policy is Retain",
		func(ctx ginkgo.SpecContext) {
			pgdb := createRetainedPostgresDatabase(ctx, namespace, testpostgres.UniqueName("retain"))

			connectionSecret := getConnectionSecret(ctx, pgdb)

			deletePostgresDatabase(ctx, pgdb)

			expectGone(ctx, pgdb)

			expectLoggedInAs(ctx, string(connectionSecret.Data[secretKeyURL]), pgdb.Spec.Database)

			retained := getConnectionSecret(ctx, pgdb)

			gomega.Expect(metav1.GetControllerOf(retained)).To(gomega.BeNil())

			expectCleanupEvent(ctx, pgdb, corev1.EventTypeNormal, dbv1alpha1.EventReasonDBRetained)
			expectCleanupEvent(ctx, pgdb, corev1.EventTypeNormal, dbv1alpha1.EventReasonSecretRetained)
		})

	ginkgo.It("finishes the deletion when the retained connection Secret is already deleted", func(ctx ginkgo.SpecContext) {
		pgdb := createRetainedPostgresDatabase(ctx, namespace, testpostgres.UniqueName("retain_no_secret"))

		switchToSecondAdminSecret(ctx, pgdb)

		expectNotReady(ctx, pgdb, dbv1alpha1.ReasonAdminSecretNotFound)

		err := k8sClient.Delete(ctx, getConnectionSecret(ctx, pgdb))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		deletePostgresDatabase(ctx, pgdb)

		expectGone(ctx, pgdb)

		expectCleanupEvent(ctx, pgdb, corev1.EventTypeWarning, dbv1alpha1.EventReasonSecretNotFound)
	})

	ginkgo.It("skips dropping a database that is not owned by the object", func(ctx ginkgo.SpecContext) {
		database := testpostgres.UniqueName("del_db_foreign")

		execAdminSQL(ctx, "CREATE DATABASE "+pgx.Identifier{database}.Sanitize())

		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, database)

		expectNotReady(ctx, pgdb, dbv1alpha1.ReasonIncorrectResource)

		deletePostgresDatabase(ctx, pgdb)

		expectGone(ctx, pgdb)

		gomega.Expect(databaseExists(ctx, database)).To(gomega.BeTrue())

		expectCleanupEvent(ctx, pgdb, corev1.EventTypeNormal, dbv1alpha1.EventReasonDatabaseDropSkipped)
		expectCleanupEvent(ctx, pgdb, corev1.EventTypeNormal, dbv1alpha1.EventReasonRoleDropped)
	})

	ginkgo.It("skips dropping a role that is not owned by the object", func(ctx ginkgo.SpecContext) {
		database := testpostgres.UniqueName("del_role_foreign")

		execAdminSQL(ctx, "CREATE ROLE "+pgx.Identifier{database}.Sanitize())

		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, database)

		expectNotReady(ctx, pgdb, dbv1alpha1.ReasonIncorrectResource)

		deletePostgresDatabase(ctx, pgdb)

		expectGone(ctx, pgdb)

		gomega.Expect(roleExists(ctx, database)).To(gomega.BeTrue())

		expectCleanupEvent(ctx, pgdb, corev1.EventTypeNormal, dbv1alpha1.EventReasonRoleDropSkipped)
	})

	ginkgo.It("keeps the finalizer when the role still owns another database", func(ctx ginkgo.SpecContext) {
		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("del_role_busy"))

		expectReady(ctx, pgdb)

		execAdminSQL(ctx, "CREATE DATABASE "+pgx.Identifier{testpostgres.UniqueName("other_db")}.Sanitize()+
			" OWNER "+pgx.Identifier{pgdb.Spec.Database}.Sanitize())

		deletePostgresDatabase(ctx, pgdb)

		expectCleanupEvent(ctx, pgdb, corev1.EventTypeWarning, dbv1alpha1.EventReasonRoleDropFailed)
		expectCleanupEvent(ctx, pgdb, corev1.EventTypeNormal, dbv1alpha1.EventReasonDatabaseDropped)

		expectFinalizerHeld(ctx, pgdb)
	})

	ginkgo.It("finishes the deletion after the Postgres connection is restored", func(ctx ginkgo.SpecContext) {
		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("del_conn"))

		expectReady(ctx, pgdb)

		setAdminURL(ctx, pgdb, withClosedPort(postgresAdminURL))

		expectNotReady(ctx, pgdb, dbv1alpha1.ReasonPostgresConnection)

		deletePostgresDatabase(ctx, pgdb)

		expectCleanupEvent(ctx, pgdb, corev1.EventTypeWarning, dbv1alpha1.EventReasonPostgresConnectionFailed)

		expectFinalizerHeld(ctx, pgdb)

		setAdminURL(ctx, pgdb, postgresAdminURL)

		expectGone(ctx, pgdb)

		gomega.Expect(databaseExists(ctx, pgdb.Spec.Database)).To(gomega.BeFalse())
	})

	ginkgo.It("finishes the deletion after the missing admin Secret is created", func(ctx ginkgo.SpecContext) {
		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("del_admin"))

		expectReady(ctx, pgdb)

		switchToSecondAdminSecret(ctx, pgdb)

		expectNotReady(ctx, pgdb, dbv1alpha1.ReasonAdminSecretNotFound)

		deletePostgresDatabase(ctx, pgdb)

		expectCleanupEvent(ctx, pgdb, corev1.EventTypeWarning, dbv1alpha1.EventReasonAdminSecretNotFound)

		expectFinalizerHeld(ctx, pgdb)

		createNamedAdminSecret(ctx, namespace, secondAdminSecretName, map[string]string{secretKeyURL: postgresAdminURL})

		expectGone(ctx, pgdb)

		gomega.Expect(databaseExists(ctx, pgdb.Spec.Database)).To(gomega.BeFalse())
	})
})

func createRetainedPostgresDatabase(ctx context.Context, namespace, database string) *dbv1alpha1.PostgresDatabase {
	pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, database)

	ready := expectReady(ctx, pgdb)

	triggerReconcile(ctx, ready)

	expectReconciledGeneration(ctx, pgdb)

	return pgdb
}

func deleteAdminSecret(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase) {
	adminSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: pgdb.Namespace, Name: pgdb.Spec.External.AdminSecretRef.Name},
	}

	err := k8sClient.Delete(ctx, adminSecret)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

func expectCleanupEvent(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase, eventType, reason string) {
	gomega.Eventually(ctx, func(g gomega.Gomega) {
		matched := eventsOfType(ctx, g, pgdb, eventType, reason)

		var cleanup []eventsv1.Event

		for _, e := range matched {
			if e.Action == dbv1alpha1.ActionCleanup {
				cleanup = append(cleanup, e)
			}
		}

		g.Expect(cleanup).NotTo(gomega.BeEmpty())
	}).Should(gomega.Succeed())
}

func expectFinalizerHeld(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase) {
	got := getPostgresDatabase(ctx, gomega.Default, pgdb)

	gomega.Expect(got.DeletionTimestamp.IsZero()).To(gomega.BeFalse())
	gomega.Expect(controllerutil.ContainsFinalizer(got, dbv1alpha1.APIGroup+"/finalizer")).To(gomega.BeTrue())
}

func roleExists(ctx context.Context, role string) bool {
	return existsInPostgres(ctx, `SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1)`, role)
}

func databaseExists(ctx context.Context, database string) bool {
	return existsInPostgres(ctx, `SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)`, database)
}

func existsInPostgres(ctx context.Context, query, name string) bool {
	ctx, cancelQuery := context.WithTimeout(ctx, queryTimeout)

	defer cancelQuery()

	conn, err := pgx.Connect(ctx, postgresAdminURL)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	defer func() { _ = conn.Close(ctx) }()

	var exists bool

	err = conn.QueryRow(ctx, query, name).Scan(&exists)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	return exists
}
