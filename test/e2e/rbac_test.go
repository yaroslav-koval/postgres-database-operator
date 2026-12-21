//go:build e2e

package e2e_test

import (
	"slices"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
)

var _ = ginkgo.Describe("RBAC", func() {
	ginkgo.It("records a Warning event and repeats it as a series", func(ctx ginkgo.SpecContext) {
		namespace := createNamespace(ctx)
		pgdb := createPostgresDatabaseWithoutWait(ctx, namespace, dbv1alpha1.DeletionPolicyRetain)

		gomega.Eventually(ctx, func(g gomega.Gomega) {
			events, err := listAdminSecretNotFoundEvents(ctx, pgdb)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(slices.ContainsFunc(events, isRepeatedSeries)).To(gomega.BeTrue(),
				"the operator must be able to create and patch events")
		}).Should(gomega.Succeed())
	})
})
