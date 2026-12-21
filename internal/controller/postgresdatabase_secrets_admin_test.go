package controller_test

import (
	"context"
	"strings"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
	"github.com/yaroslav-koval/postgres-database-operator/internal/testpostgres"
)

const (
	secondAdminSecretName = "admin-second"
	secondPostgresName    = "second"
)

var _ = ginkgo.Describe("PostgresDatabase finalizer on the admin Secret", func() {
	var namespace string

	ginkgo.BeforeEach(func(ctx ginkgo.SpecContext) {
		namespace = createNamespace(ctx)
	})

	ginkgo.It("adds its finalizer to the admin Secret", func(ctx ginkgo.SpecContext) {
		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("admin_fin"))

		expectReady(ctx, pgdb)

		expectAdminSecretFinalizer(ctx, namespace, adminSecretName, adminSecretFinalizer(pgdb), true)
	})

	ginkgo.It("keeps one finalizer per object on a shared admin Secret", func(ctx ginkgo.SpecContext) {
		first := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("admin_first"))

		second := newPostgresDatabase(namespace, secondPostgresName, adminSecretName)

		second.Spec.Database = testpostgres.UniqueName("admin_second")

		err := k8sClient.Create(ctx, second)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		expectReady(ctx, first)
		expectReady(ctx, second)

		expectAdminSecretFinalizer(ctx, namespace, adminSecretName, adminSecretFinalizer(first), true)
		expectAdminSecretFinalizer(ctx, namespace, adminSecretName, adminSecretFinalizer(second), true)

		deletePostgresDatabase(ctx, first)

		expectGone(ctx, first)

		expectAdminSecretFinalizer(ctx, namespace, adminSecretName, adminSecretFinalizer(first), false)
		expectAdminSecretFinalizer(ctx, namespace, adminSecretName, adminSecretFinalizer(second), true)
	})

	ginkgo.It("removes its finalizer from the admin Secret when the deletion policy is Delete", func(ctx ginkgo.SpecContext) {
		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("admin_del"))

		expectReady(ctx, pgdb)

		expectAdminSecretFinalizer(ctx, namespace, adminSecretName, adminSecretFinalizer(pgdb), true)

		deletePostgresDatabase(ctx, pgdb)

		expectGone(ctx, pgdb)

		expectAdminSecretFinalizer(ctx, namespace, adminSecretName, adminSecretFinalizer(pgdb), false)
	})

	ginkgo.It("removes its finalizer from the admin Secret when the deletion policy is Retain", func(ctx ginkgo.SpecContext) {
		pgdb := createRetainedPostgresDatabase(ctx, namespace, testpostgres.UniqueName("admin_retain"))

		expectAdminSecretFinalizer(ctx, namespace, adminSecretName, adminSecretFinalizer(pgdb), true)

		deletePostgresDatabase(ctx, pgdb)

		expectGone(ctx, pgdb)

		expectAdminSecretFinalizer(ctx, namespace, adminSecretName, adminSecretFinalizer(pgdb), false)
	})

	ginkgo.It("keeps an admin Secret that a user deleted while it is in use, until the object is deleted",
		func(ctx ginkgo.SpecContext) {
			pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("admin_inuse"))

			expectReady(ctx, pgdb)

			expectAdminSecretFinalizer(ctx, namespace, adminSecretName, adminSecretFinalizer(pgdb), true)

			deleteAdminSecret(ctx, pgdb)

			expectAdminSecretTerminating(ctx, namespace, adminSecretName)
			expectAdminSecretInUseEvent(ctx, namespace, adminSecretName, pgdb)
			expectReady(ctx, pgdb)

			deletePostgresDatabase(ctx, pgdb)

			expectGone(ctx, pgdb)
			expectAdminSecretGone(ctx, namespace, adminSecretName)

			gomega.Expect(databaseExists(ctx, pgdb.Spec.Database)).To(gomega.BeFalse())
		})

	ginkgo.It("moves its finalizer to another admin Secret when the reference changes", func(ctx ginkgo.SpecContext) {
		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("admin_move"))

		expectReady(ctx, pgdb)

		createNamedAdminSecret(ctx, namespace, secondAdminSecretName, map[string]string{secretKeyURL: postgresAdminURL})

		switchToSecondAdminSecret(ctx, pgdb)

		expectAdminSecretFinalizer(ctx, namespace, secondAdminSecretName, adminSecretFinalizer(pgdb), true)
		expectAdminSecretFinalizer(ctx, namespace, adminSecretName, adminSecretFinalizer(pgdb), false)
	})

	ginkgo.It("keeps the old finalizer while the new admin Secret is missing and moves it when it appears",
		func(ctx ginkgo.SpecContext) {
			pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("admin_missing"))

			expectReady(ctx, pgdb)

			switchToSecondAdminSecret(ctx, pgdb)

			expectNotReady(ctx, pgdb, dbv1alpha1.ReasonAdminSecretNotFound)

			expectAdminSecretFinalizer(ctx, namespace, adminSecretName, adminSecretFinalizer(pgdb), true)

			createNamedAdminSecret(ctx, namespace, secondAdminSecretName, map[string]string{secretKeyURL: postgresAdminURL})

			expectReady(ctx, pgdb)

			expectAdminSecretFinalizer(ctx, namespace, secondAdminSecretName, adminSecretFinalizer(pgdb), true)
			expectAdminSecretFinalizer(ctx, namespace, adminSecretName, adminSecretFinalizer(pgdb), false)
		})

	ginkgo.It("adds its finalizer to an admin Secret with a wrong key", func(ctx ginkgo.SpecContext) {
		adminSecret := createAdminSecret(ctx, namespace, map[string]string{"other": "value"})

		pgdb := newPostgresDatabase(namespace, "wrong-key", adminSecret.Name)

		err := k8sClient.Create(ctx, pgdb)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		expectNotReady(ctx, pgdb, dbv1alpha1.ReasonIncorrectResource)

		expectAdminSecretFinalizer(ctx, namespace, adminSecretName, adminSecretFinalizer(pgdb), true)
	})
})

func adminSecretFinalizer(pgdb *dbv1alpha1.PostgresDatabase) string {
	return dbv1alpha1.APIGroup + "/" + string(pgdb.UID)
}

func expectAdminSecretFinalizer(ctx context.Context, namespace, name, finalizer string, present bool) {
	gomega.Eventually(ctx, func(g gomega.Gomega) {
		secret := getSecret(ctx, g, namespace, name)

		got := controllerutil.ContainsFinalizer(secret, finalizer)

		g.Expect(got).To(gomega.Equal(present), "finalizer %q on Secret %q: want present=%t", finalizer, name, present)
	}).Should(gomega.Succeed())
}

func expectAdminSecretTerminating(ctx context.Context, namespace, name string) {
	gomega.Eventually(ctx, func(g gomega.Gomega) {
		secret := getSecret(ctx, g, namespace, name)

		g.Expect(secret.DeletionTimestamp.IsZero()).To(gomega.BeFalse(), "Secret %q has no deletion timestamp", name)
	}).Should(gomega.Succeed())
}

func expectAdminSecretGone(ctx context.Context, namespace, name string) {
	gomega.Eventually(ctx, func(g gomega.Gomega) {
		err := k8sClient.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &corev1.Secret{})

		g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "Secret %q still exists", name)
	}).Should(gomega.Succeed())
}

func getSecret(ctx context.Context, g gomega.Gomega, namespace, name string) *corev1.Secret {
	secret := &corev1.Secret{}

	err := k8sClient.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, secret)
	g.Expect(err).NotTo(gomega.HaveOccurred())

	return secret
}

func expectAdminSecretInUseEvent(
	ctx context.Context, namespace, secretName string, pgdb *dbv1alpha1.PostgresDatabase,
) {
	gomega.Eventually(ctx, func(g gomega.Gomega) {
		list := &eventsv1.EventList{}

		err := k8sClient.List(ctx, list, client.InNamespace(namespace))
		g.Expect(err).NotTo(gomega.HaveOccurred())

		var matched []eventsv1.Event

		for _, e := range list.Items {
			if e.Regarding.Kind == "Secret" && e.Regarding.Name == secretName &&
				e.Type == corev1.EventTypeWarning && e.Reason == dbv1alpha1.EventReasonAdminSecretInUse {
				matched = append(matched, e)
			}
		}

		g.Expect(matched).NotTo(gomega.BeEmpty(), "no AdminSecretInUse event regarding Secret %q", secretName)

		for _, e := range matched {
			g.Expect(e.Related).NotTo(gomega.BeNil(), "event has no related object")
			g.Expect(e.Related.Name).To(gomega.Equal(pgdb.Name))
			g.Expect(strings.Contains(e.Note, pgdb.Name)).To(gomega.BeTrue(), "event note does not name the object")
			g.Expect(strings.Contains(e.Note, postgresAdminURL)).To(gomega.BeFalse(), "event note holds the admin URL")
		}
	}).Should(gomega.Succeed())
}

func switchToSecondAdminSecret(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase) {
	current := getPostgresDatabase(ctx, gomega.Default, pgdb)

	changed := current.DeepCopy()

	changed.Spec.External.AdminSecretRef.Name = secondAdminSecretName

	err := k8sClient.Patch(ctx, changed, client.MergeFrom(current))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}
