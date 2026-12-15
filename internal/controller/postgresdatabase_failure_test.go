package controller_test

import (
	"context"
	"net/url"

	"github.com/jackc/pgx/v5"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
	"github.com/yaroslav-koval/postgres-database-operator/internal/testpostgres"
)

const (
	closedPortHost  = "127.0.0.1:1"
	changedPassword = "changed-outside-the-operator"
)

var _ = ginkgo.Describe("PostgresDatabase provision failures", func() {
	var namespace string

	ginkgo.BeforeEach(func(ctx ginkgo.SpecContext) {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "test-"}}

		err := k8sClient.Create(ctx, ns)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		namespace = ns.Name
	})

	ginkgo.It("reports a failed connection to Postgres", func(ctx ginkgo.SpecContext) {
		database := testpostgres.UniqueName("conn_failed")

		pgdb := createPostgresDatabase(ctx, namespace, withClosedPort(postgresAdminURL), database)

		expectNotReady(ctx, pgdb, dbv1alpha1.ReasonPostgresConnection)
		expectEvent(ctx, pgdb, corev1.EventTypeWarning, dbv1alpha1.EventReasonPostgresConnectionFailed)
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

	ginkgo.It("reports an admin Secret that was changed to another server", func(ctx ginkgo.SpecContext) {
		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("admin_moved"))

		expectReady(ctx, pgdb)

		changeAdminServer(ctx, pgdb)

		expectNotReady(ctx, pgdb, dbv1alpha1.ReasonIncorrectResource)
		expectEvent(ctx, pgdb, corev1.EventTypeWarning, dbv1alpha1.EventReasonAdminServerChanged)
	})

	ginkgo.It("reports a role password that was changed outside the operator", func(ctx ginkgo.SpecContext) {
		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("pwd_changed"))

		ready := expectReady(ctx, pgdb)

		execAdminSQL(ctx, "ALTER ROLE "+pgx.Identifier{pgdb.Spec.Database}.Sanitize()+" PASSWORD '"+changedPassword+"'")

		triggerReconcile(ctx, ready)

		expectNotReady(ctx, pgdb, dbv1alpha1.ReasonIncorrectResource)
		expectEvent(ctx, pgdb, corev1.EventTypeWarning, dbv1alpha1.EventReasonPasswordMismatch)
	})

	ginkgo.It("reports an existing connection Secret without the url key", func(ctx ginkgo.SpecContext) {
		connectionSecret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      provisionName + "-connection",
				Namespace: namespace,
				Labels:    map[string]string{dbv1alpha1.WatchedLabel: dbv1alpha1.WatchedValue},
			},
			StringData: map[string]string{"other": "value"},
		}

		err := k8sClient.Create(ctx, connectionSecret)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("secret_no_url"))

		expectNotReady(ctx, pgdb, dbv1alpha1.ReasonIncorrectResource)
		expectEvent(ctx, pgdb, corev1.EventTypeWarning, dbv1alpha1.EventReasonSecretIncorrectKey)
	})
})

func withClosedPort(adminURL string) string {
	parsed, err := url.Parse(adminURL)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	parsed.Host = closedPortHost

	return parsed.String()
}

func execAdminSQL(ctx context.Context, statement string) {
	ctx, cancelQuery := context.WithTimeout(ctx, queryTimeout)

	defer cancelQuery()

	conn, err := pgx.Connect(ctx, postgresAdminURL)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	defer func() { _ = conn.Close(ctx) }()

	_, err = conn.Exec(ctx, statement)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

func changeAdminServer(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase) {
	adminSecret := &corev1.Secret{}

	err := k8sClient.Get(ctx, types.NamespacedName{
		Namespace: pgdb.Namespace,
		Name:      pgdb.Spec.External.AdminSecretRef.Name,
	}, adminSecret)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	base := adminSecret.DeepCopy()

	adminSecret.StringData = map[string]string{secretKeyURL: withClosedPort(postgresAdminURL)}

	err = k8sClient.Patch(ctx, adminSecret, client.MergeFrom(base))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}
