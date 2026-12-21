//go:build e2e

package e2e_test

import (
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
)

var _ = ginkgo.Describe("Provisioning", func() {
	ginkgo.It("lets an app Pod log in with the connection Secret", func(ctx ginkgo.SpecContext) {
		namespace := createNamespace(ctx)
		copyAdminSecret(ctx, namespace)

		pgdb := createPostgresDatabase(ctx, namespace, dbv1alpha1.DeletionPolicyDelete)

		phase := runPsql(ctx, namespace, connectionSecretName(pgdb), "select 1")

		gomega.Expect(phase).To(gomega.Equal(corev1.PodSucceeded))
	})
})
