package controller_test

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
	"github.com/yaroslav-koval/postgres-database-operator/internal/testpostgres"
)

const (
	queryTimeout = 10 * time.Second

	secretKeyURL      = "url"
	secretKeyPassword = "password"

	provisionName = "provision"
)

var _ = ginkgo.Describe("PostgresDatabase provisioning", func() {
	var namespace string

	ginkgo.BeforeEach(func(ctx ginkgo.SpecContext) {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "test-"}}

		err := k8sClient.Create(ctx, ns)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		namespace = ns.Name
	})

	ginkgo.It("provisions the role, the database and the connection Secret", func(ctx ginkgo.SpecContext) {
		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("provision"))

		ready := expectReady(ctx, pgdb)
		connectionSecret := getConnectionSecret(ctx, pgdb)

		gomega.Expect(ready.Status.SecretName).To(gomega.Equal(pgdb.Name + "-connection"))
		gomega.Expect(metav1.IsControlledBy(connectionSecret, ready)).To(gomega.BeTrue())

		expectLoggedInAs(ctx, string(connectionSecret.Data[secretKeyURL]), pgdb.Spec.Database)

		expectEvent(ctx, pgdb, corev1.EventTypeNormal, dbv1alpha1.EventReasonSecretProvisioned)
		expectEvent(ctx, pgdb, corev1.EventTypeNormal, dbv1alpha1.EventReasonRoleCreated)
		expectEvent(ctx, pgdb, corev1.EventTypeNormal, dbv1alpha1.EventReasonDatabaseCreated)
	})

	ginkgo.It("changes nothing on a second reconcile", func(ctx ginkgo.SpecContext) {
		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("provision"))

		ready := expectReady(ctx, pgdb)
		secretBefore := getConnectionSecret(ctx, pgdb)

		expectEvent(ctx, pgdb, corev1.EventTypeNormal, dbv1alpha1.EventReasonRoleCreated)
		expectEvent(ctx, pgdb, corev1.EventTypeNormal, dbv1alpha1.EventReasonDatabaseCreated)

		triggerReconcile(ctx, ready)

		expectReconciledGeneration(ctx, pgdb)

		secretAfter := getConnectionSecret(ctx, pgdb)

		passwordUnchanged := string(secretAfter.Data[secretKeyPassword]) == string(secretBefore.Data[secretKeyPassword])
		urlUnchanged := string(secretAfter.Data[secretKeyURL]) == string(secretBefore.Data[secretKeyURL])

		gomega.Expect(passwordUnchanged).To(gomega.BeTrue(), "connection Secret password changed")
		gomega.Expect(urlUnchanged).To(gomega.BeTrue(), "connection Secret url changed")

		expectLoggedInAs(ctx, string(secretAfter.Data[secretKeyURL]), pgdb.Spec.Database)

		roleEvents := eventsOfType(ctx, gomega.Default, pgdb, corev1.EventTypeNormal, dbv1alpha1.EventReasonRoleCreated)
		databaseEvents := eventsOfType(ctx, gomega.Default, pgdb, corev1.EventTypeNormal,
			dbv1alpha1.EventReasonDatabaseCreated)

		gomega.Expect(roleEvents).To(gomega.HaveLen(1))
		gomega.Expect(databaseEvents).To(gomega.HaveLen(1))
	})
})

func createPostgresDatabase(ctx context.Context, namespace, adminURL, database string) *dbv1alpha1.PostgresDatabase {
	adminSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "admin",
			Namespace: namespace,
			Labels:    map[string]string{dbv1alpha1.WatchedLabel: dbv1alpha1.WatchedValue},
		},
		StringData: map[string]string{secretKeyURL: adminURL},
	}

	err := k8sClient.Create(ctx, adminSecret)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	pgdb := newPostgresDatabase(namespace, provisionName, adminSecret.Name)

	pgdb.Spec.Database = database

	err = k8sClient.Create(ctx, pgdb)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	return pgdb
}

func expectReady(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase) *dbv1alpha1.PostgresDatabase {
	var ready *dbv1alpha1.PostgresDatabase

	gomega.Eventually(ctx, func(g gomega.Gomega) {
		got := getPostgresDatabase(ctx, g, pgdb)

		condition := meta.FindStatusCondition(got.Status.Conditions, dbv1alpha1.ConditionReady)
		g.Expect(condition).NotTo(gomega.BeNil())
		g.Expect(condition.Status).To(gomega.Equal(metav1.ConditionTrue))
		g.Expect(condition.Reason).To(gomega.Equal(dbv1alpha1.ReasonProvisioned))

		ready = got
	}).Should(gomega.Succeed())

	return ready
}

func getConnectionSecret(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase) *corev1.Secret {
	secret := &corev1.Secret{}

	err := k8sClient.Get(ctx, types.NamespacedName{Namespace: pgdb.Namespace, Name: pgdb.Name + "-connection"}, secret)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	return secret
}

func expectLoggedInAs(ctx context.Context, connectionURL, database string) {
	ctx, cancelQuery := context.WithTimeout(ctx, queryTimeout)

	defer cancelQuery()

	conn, err := pgx.Connect(ctx, connectionURL)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	defer func() { _ = conn.Close(ctx) }()

	var user, currentDatabase string

	err = conn.QueryRow(ctx, `SELECT current_user, current_database()`).Scan(&user, &currentDatabase)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	gomega.Expect(user).To(gomega.Equal(database))
	gomega.Expect(currentDatabase).To(gomega.Equal(database))
}

func triggerReconcile(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase) {
	changed := pgdb.DeepCopy()

	changed.Spec.DeletionPolicy = dbv1alpha1.DeletionPolicyRetain

	err := k8sClient.Patch(ctx, changed, client.MergeFrom(pgdb))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

func expectReconciledGeneration(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase) {
	gomega.Eventually(ctx, func(g gomega.Gomega) {
		got := getPostgresDatabase(ctx, g, pgdb)

		condition := meta.FindStatusCondition(got.Status.Conditions, dbv1alpha1.ConditionReady)
		g.Expect(condition).NotTo(gomega.BeNil())
		g.Expect(condition.Status).To(gomega.Equal(metav1.ConditionTrue))
		g.Expect(condition.ObservedGeneration).To(gomega.Equal(got.Generation))
	}).Should(gomega.Succeed())
}
