package controller_test

import (
	"net/url"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
	"github.com/yaroslav-koval/postgres-database-operator/internal/testpostgres"
)

const (
	secretKeyPassword  = "password"
	wrongAdminPassword = "wrong-password"
)

var _ = ginkgo.Describe("PostgresDatabase admin and connection Secrets", func() {
	var namespace string

	ginkgo.BeforeEach(func(ctx ginkgo.SpecContext) {
		namespace = createNamespace(ctx)
	})

	ginkgo.It("reports a missing admin Secret and creates nothing", func(ctx ginkgo.SpecContext) {
		pgdb := newPostgresDatabase(namespace, "missing-admin", "no-such-secret")

		err := k8sClient.Create(ctx, pgdb)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		expectNotReady(ctx, pgdb, dbv1alpha1.ReasonAdminSecretNotFound)
		expectEvent(ctx, pgdb, corev1.EventTypeWarning, dbv1alpha1.EventReasonAdminSecretNotFound)
		expectNoConnectionSecret(ctx, pgdb)
	})

	ginkgo.It("reports an incorrect admin Secret key and creates nothing", func(ctx ginkgo.SpecContext) {
		adminSecret := createAdminSecret(ctx, namespace, map[string]string{"other": "value"})

		pgdb := newPostgresDatabase(namespace, "incorrect-key", adminSecret.Name)

		err := k8sClient.Create(ctx, pgdb)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		expectNotReady(ctx, pgdb, dbv1alpha1.ReasonIncorrectResource)
		expectEvent(ctx, pgdb, corev1.EventTypeWarning, dbv1alpha1.EventReasonAdminSecretIncorrectKey)
		expectNoConnectionSecret(ctx, pgdb)
	})

	ginkgo.It("creates the connection Secret owned by the object and reports it", func(ctx ginkgo.SpecContext) {
		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("provision"))

		ready := expectReady(ctx, pgdb)
		connectionSecret := getConnectionSecret(ctx, pgdb)

		gomega.Expect(ready.Status.SecretName).To(gomega.Equal(pgdb.Name + "-connection"))
		gomega.Expect(metav1.IsControlledBy(connectionSecret, ready)).To(gomega.BeTrue())

		expectEvent(ctx, pgdb, corev1.EventTypeNormal, dbv1alpha1.EventReasonSecretProvisioned)
	})

	ginkgo.It("keeps the connection Secret password and url on a second reconcile", func(ctx ginkgo.SpecContext) {
		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("provision"))

		ready := expectReady(ctx, pgdb)
		secretBefore := getConnectionSecret(ctx, pgdb)

		triggerReconcile(ctx, ready)

		expectReconciledGeneration(ctx, pgdb)

		secretAfter := getConnectionSecret(ctx, pgdb)

		passwordUnchanged := string(secretAfter.Data[secretKeyPassword]) == string(secretBefore.Data[secretKeyPassword])
		urlUnchanged := string(secretAfter.Data[secretKeyURL]) == string(secretBefore.Data[secretKeyURL])

		gomega.Expect(passwordUnchanged).To(gomega.BeTrue(), "connection Secret password changed")
		gomega.Expect(urlUnchanged).To(gomega.BeTrue(), "connection Secret url changed")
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

	ginkgo.It("reports an admin Secret that was changed to another server", func(ctx ginkgo.SpecContext) {
		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("admin_moved"))

		expectReady(ctx, pgdb)

		changeAdminServer(ctx, pgdb)

		expectNotReady(ctx, pgdb, dbv1alpha1.ReasonIncorrectResource)
		expectEvent(ctx, pgdb, corev1.EventTypeWarning, dbv1alpha1.EventReasonAdminServerChanged)
	})

	ginkgo.It("recovers when the missing admin Secret is created", func(ctx ginkgo.SpecContext) {
		pgdb := newPostgresDatabase(namespace, "recover-missing", adminSecretName)

		pgdb.Spec.Database = testpostgres.UniqueName("recover_missing")

		err := k8sClient.Create(ctx, pgdb)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		expectNotReady(ctx, pgdb, dbv1alpha1.ReasonAdminSecretNotFound)

		createAdminSecret(ctx, namespace, map[string]string{secretKeyURL: postgresAdminURL})

		expectReady(ctx, pgdb)
	})

	ginkgo.It("recovers when the key is added to the admin Secret", func(ctx ginkgo.SpecContext) {
		adminSecret := createAdminSecret(ctx, namespace, map[string]string{"other": "value"})

		pgdb := newPostgresDatabase(namespace, "recover-key", adminSecret.Name)

		pgdb.Spec.Database = testpostgres.UniqueName("recover_key")

		err := k8sClient.Create(ctx, pgdb)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		expectNotReady(ctx, pgdb, dbv1alpha1.ReasonIncorrectResource)

		setAdminURL(ctx, pgdb, postgresAdminURL)

		expectReady(ctx, pgdb)
	})

	ginkgo.DescribeTable("recovers when the admin Secret url is fixed after a failed connection",
		func(ctx ginkgo.SpecContext, brokenURL func(adminURL string) string) {
			pgdb := createPostgresDatabase(ctx, namespace, brokenURL(postgresAdminURL),
				testpostgres.UniqueName("recover_url"))

			expectNotReady(ctx, pgdb, dbv1alpha1.ReasonPostgresConnection)
			expectNoConnectionSecret(ctx, pgdb)

			setAdminURL(ctx, pgdb, postgresAdminURL)

			expectReady(ctx, pgdb)

			connectionSecret := getConnectionSecret(ctx, pgdb)

			expectLoggedInAs(ctx, string(connectionSecret.Data[secretKeyURL]), pgdb.Spec.Database)
		},
		ginkgo.Entry("wrong port", withClosedPort),
		ginkgo.Entry("wrong password", withWrongPassword),
	)
})

func withWrongPassword(adminURL string) string {
	parsed, err := url.Parse(adminURL)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	parsed.User = url.UserPassword(parsed.User.Username(), wrongAdminPassword)

	return parsed.String()
}
