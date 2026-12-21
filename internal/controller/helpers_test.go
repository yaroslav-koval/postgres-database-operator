package controller_test

import (
	"context"
	"net"
	"net/url"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
)

const (
	queryTimeout = 10 * time.Second

	secretKeyURL = "url"

	provisionName   = "provision"
	adminSecretName = "admin"

	closedPortHost = "127.0.0.1:1"
)

func createNamespace(ctx context.Context) string {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "test-"}}

	err := k8sClient.Create(ctx, ns)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	return ns.Name
}

func createPostgresDatabase(ctx context.Context, namespace, adminURL, database string) *dbv1alpha1.PostgresDatabase {
	adminSecret := createAdminSecret(ctx, namespace, map[string]string{secretKeyURL: adminURL})

	pgdb := newPostgresDatabase(namespace, provisionName, adminSecret.Name)

	pgdb.Spec.Database = database

	err := k8sClient.Create(ctx, pgdb)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	return pgdb
}

func createAdminSecret(ctx context.Context, namespace string, data map[string]string) *corev1.Secret {
	return createNamedAdminSecret(ctx, namespace, adminSecretName, data)
}

func createNamedAdminSecret(ctx context.Context, namespace, name string, data map[string]string) *corev1.Secret {
	adminSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels:    map[string]string{dbv1alpha1.WatchedLabel: dbv1alpha1.WatchedValue},
		},
		StringData: data,
	}

	err := k8sClient.Create(ctx, adminSecret)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	return adminSecret
}

func newPostgresDatabase(namespace, name, adminSecretName string) *dbv1alpha1.PostgresDatabase {
	return &dbv1alpha1.PostgresDatabase{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: dbv1alpha1.PostgresDatabaseSpec{
			Database: "app_db",
			External: dbv1alpha1.ExternalSpec{
				AdminSecretRef: dbv1alpha1.SecretKeyRef{Name: adminSecretName, Key: "url"},
			},
		},
	}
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

func getPostgresDatabase(ctx context.Context, g gomega.Gomega, pgdb *dbv1alpha1.PostgresDatabase) *dbv1alpha1.PostgresDatabase {
	got := &dbv1alpha1.PostgresDatabase{}

	err := k8sClient.Get(ctx, client.ObjectKeyFromObject(pgdb), got)
	g.Expect(err).NotTo(gomega.HaveOccurred())

	return got
}

func deletePostgresDatabase(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase) {
	err := k8sClient.Delete(ctx, pgdb)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

func expectGone(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase) {
	gomega.Eventually(ctx, func(g gomega.Gomega) {
		err := k8sClient.Get(ctx, client.ObjectKeyFromObject(pgdb), &dbv1alpha1.PostgresDatabase{})

		g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue())
	}).Should(gomega.Succeed())
}

func expectNotReady(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase, reason string) {
	gomega.Eventually(ctx, func(g gomega.Gomega) {
		got := getPostgresDatabase(ctx, g, pgdb)

		ready := meta.FindStatusCondition(got.Status.Conditions, dbv1alpha1.ConditionReady)
		g.Expect(ready).NotTo(gomega.BeNil())
		g.Expect(ready.Status).To(gomega.Equal(metav1.ConditionFalse))
		g.Expect(ready.Reason).To(gomega.Equal(reason))
	}).Should(gomega.Succeed())
}

func expectEvent(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase, eventType, reason string) {
	gomega.Eventually(ctx, func(g gomega.Gomega) {
		g.Expect(eventsOfType(ctx, g, pgdb, eventType, reason)).To(gomega.Not(gomega.BeEmpty()))
	}).Should(gomega.Succeed())
}

func eventsOfType(
	ctx context.Context, g gomega.Gomega, pgdb *dbv1alpha1.PostgresDatabase, eventType, reason string,
) []eventsv1.Event {
	list := &eventsv1.EventList{}

	err := k8sClient.List(ctx, list, client.InNamespace(pgdb.Namespace))
	g.Expect(err).NotTo(gomega.HaveOccurred())

	var matched []eventsv1.Event

	for _, e := range list.Items {
		if e.Regarding.Name == pgdb.Name && e.Type == eventType && e.Reason == reason {
			matched = append(matched, e)
		}
	}

	return matched
}

func expectNoConnectionSecret(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase) {
	connectionSecret := &corev1.Secret{}

	err := k8sClient.Get(ctx, types.NamespacedName{Namespace: pgdb.Namespace, Name: pgdb.Name + "-connection"},
		connectionSecret)
	gomega.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue())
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
	setAdminURL(ctx, pgdb, withOtherHost(postgresAdminURL))
}

func setAdminURL(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase, adminURL string) {
	adminSecret := &corev1.Secret{}

	err := k8sClient.Get(ctx, types.NamespacedName{
		Namespace: pgdb.Namespace,
		Name:      pgdb.Spec.External.AdminSecretRef.Name,
	}, adminSecret)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	base := adminSecret.DeepCopy()

	adminSecret.StringData = map[string]string{secretKeyURL: adminURL}

	err = k8sClient.Patch(ctx, adminSecret, client.MergeFrom(base))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

func withClosedPort(adminURL string) string {
	parsed, err := url.Parse(adminURL)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	parsed.Host = closedPortHost

	return parsed.String()
}

func withOtherHost(adminURL string) string {
	parsed, err := url.Parse(adminURL)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	parsed.Host = net.JoinHostPort(otherHostName(parsed.Hostname()), parsed.Port())

	return parsed.String()
}

func otherHostName(host string) string {
	if host == "localhost" {
		return "127.0.0.1"
	}

	return "localhost"
}
