package controller_test

import (
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
	"github.com/yaroslav-koval/postgres-database-operator/internal/testpostgres"
)

var _ = ginkgo.Describe("PostgresDatabase finalizer and deletion", func() {
	var namespace string

	ginkgo.BeforeEach(func(ctx ginkgo.SpecContext) {
		namespace = createNamespace(ctx)
	})

	ginkgo.It("adds the finalizer to a new object", func(ctx ginkgo.SpecContext) {
		pgdb := createPostgresDatabase(ctx, namespace, postgresAdminURL, testpostgres.UniqueName("finalizer"))

		gomega.Eventually(ctx, func(g gomega.Gomega) {
			got := getPostgresDatabase(ctx, g, pgdb)

			g.Expect(controllerutil.ContainsFinalizer(got, dbv1alpha1.APIGroup+"/finalizer")).To(gomega.BeTrue())
		}).Should(gomega.Succeed())
	})
})
