//go:build e2e

package e2e_test

import (
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
)

const operatorFinalizer = dbv1alpha1.APIGroup + "/finalizer"

var _ = ginkgo.Describe("Namespace deletion", func() {
	ginkgo.It("deletes a namespace after its PostgresDatabase was deleted first", func(ctx ginkgo.SpecContext) {
		namespace := createNamespace(ctx)
		copyAdminSecret(ctx, namespace)

		pgdb := createPostgresDatabase(ctx, namespace, dbv1alpha1.DeletionPolicyDelete)

		deletePostgresDatabase(ctx, pgdb)

		deleteNamespace(ctx, namespace)
		waitNamespaceGone(ctx, namespace)
	})

	ginkgo.It("deletes a namespace with a Retain PostgresDatabase and keeps the database",
		func(ctx ginkgo.SpecContext) {
			namespace := createNamespace(ctx)
			copyAdminSecret(ctx, namespace)

			pgdb := createPostgresDatabase(ctx, namespace, dbv1alpha1.DeletionPolicyRetain)

			appNamespace := createNamespace(ctx)
			secretCopy := copyConnectionSecret(ctx, pgdb, appNamespace)

			deleteNamespace(ctx, namespace)
			waitNamespaceGone(ctx, namespace)

			phase := runPsql(ctx, appNamespace, secretCopy)

			gomega.Expect(phase).To(gomega.Equal(corev1.PodSucceeded), "the database must still exist")
		})

	ginkgo.It("keeps the namespace in Terminating when the admin Secret is gone before the cleanup",
		func(ctx ginkgo.SpecContext) {
			namespace := createNamespace(ctx)
			copyAdminSecret(ctx, namespace)

			pgdb := createPostgresDatabase(ctx, namespace, dbv1alpha1.DeletionPolicyDelete)

			deleteSecretAndWaitGone(ctx, namespace, adminSecretName)

			deleteNamespace(ctx, namespace)

			gomega.Eventually(ctx, func(g gomega.Gomega) {
				ns := &corev1.Namespace{}

				getErr := k8sClient.Get(ctx, client.ObjectKey{Name: namespace}, ns)
				g.Expect(getErr).NotTo(gomega.HaveOccurred())

				condition := namespaceCondition(ns, corev1.NamespaceFinalizersRemaining)
				g.Expect(condition).NotTo(gomega.BeNil())
				g.Expect(condition.Status).To(gomega.Equal(corev1.ConditionTrue))
			}).Should(gomega.Succeed(), "the namespace must report the remaining finalizers")

			err := k8sClient.Get(ctx, client.ObjectKeyFromObject(pgdb), pgdb)

			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(pgdb.DeletionTimestamp).NotTo(gomega.BeNil(),
				"the PostgresDatabase must be marked as deleted")
			gomega.Expect(pgdb.Finalizers).To(gomega.ContainElement(operatorFinalizer),
				"the operator finalizer must stay: the cleanup cannot run without the admin Secret")

			removeFinalizer(ctx, pgdb, operatorFinalizer)
			waitNamespaceGone(ctx, namespace)
		})
})
