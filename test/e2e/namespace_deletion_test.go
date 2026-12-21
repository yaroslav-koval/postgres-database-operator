//go:build e2e

package e2e_test

import (
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
)

var _ = ginkgo.Describe("Namespace deletion", func() {
	ginkgo.It("deletes a namespace after its PostgresDatabase was deleted first", func(ctx ginkgo.SpecContext) {
		namespace := createNamespace(ctx)
		copyAdminSecret(ctx, namespace)

		pgdb := createPostgresDatabase(ctx, namespace, dbv1alpha1.DeletionPolicyDelete)

		deletePostgresDatabase(ctx, pgdb)

		deleteNamespace(ctx, namespace)
		waitNamespaceGone(ctx, namespace)
	})

	ginkgo.It("deletes a namespace with a Delete PostgresDatabase and deletes the database",
		func(ctx ginkgo.SpecContext) {
			namespace := createNamespace(ctx)
			copyAdminSecret(ctx, namespace)

			pgdb := createPostgresDatabase(ctx, namespace, dbv1alpha1.DeletionPolicyDelete)

			appNamespace := createNamespace(ctx)
			secretCopy := copyConnectionSecret(ctx, pgdb, appNamespace)

			deleteNamespace(ctx, namespace)
			waitNamespaceGone(ctx, namespace)

			phase := runPsql(ctx, appNamespace, secretCopy)

			gomega.Expect(phase).To(gomega.Equal(corev1.PodFailed), "the database must be dropped")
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
})
