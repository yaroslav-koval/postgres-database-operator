//go:build e2e

package e2e_test

import (
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
)

var _ = ginkgo.Describe("Deletion", func() {
	ginkgo.It("garbage collects the connection Secret and rejects the app login after a delete with the Delete policy",
		func(ctx ginkgo.SpecContext) {
			namespace := createNamespace(ctx)
			copyAdminSecret(ctx, namespace)

			pgdb := createPostgresDatabase(ctx, namespace, dbv1alpha1.DeletionPolicyDelete)
			secretCopy := copyConnectionSecret(ctx, pgdb)

			deletePostgresDatabase(ctx, pgdb)

			gomega.Eventually(ctx, func(g gomega.Gomega) {
				getErr := k8sClient.Get(ctx,
					client.ObjectKey{Namespace: namespace, Name: connectionSecretName(pgdb)}, &corev1.Secret{})
				g.Expect(apierrors.IsNotFound(getErr)).To(gomega.BeTrue())
			}).Should(gomega.Succeed())

			phase := runPsql(ctx, namespace, secretCopy, "select 1")

			gomega.Expect(phase).To(gomega.Equal(corev1.PodFailed))
		})

	ginkgo.It("keeps the connection Secret and the app login after a delete with the Retain policy",
		func(ctx ginkgo.SpecContext) {
			namespace := createNamespace(ctx)
			copyAdminSecret(ctx, namespace)

			pgdb := createPostgresDatabase(ctx, namespace, dbv1alpha1.DeletionPolicyRetain)

			deletePostgresDatabase(ctx, pgdb)

			err := k8sClient.Get(ctx, client.ObjectKeyFromObject(pgdb), &dbv1alpha1.PostgresDatabase{})

			gomega.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(),
				"PostgresDatabase must not exist, Get returned: %v", err)

			err = k8sClient.Get(ctx,
				client.ObjectKey{Namespace: namespace, Name: connectionSecretName(pgdb)}, &corev1.Secret{})

			gomega.Expect(err).NotTo(gomega.HaveOccurred())

			phase := runPsql(ctx, namespace, connectionSecretName(pgdb), "select 1")

			gomega.Expect(phase).To(gomega.Equal(corev1.PodSucceeded),
				"the app login must still work: the connection Secret is valid and the database exists")
		})
})
