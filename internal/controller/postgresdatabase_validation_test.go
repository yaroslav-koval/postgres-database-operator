package controller_test

import (
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var _ = ginkgo.Describe("PostgresDatabase validation", func() {
	var namespace string

	ginkgo.BeforeEach(func(ctx ginkgo.SpecContext) {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "test-"}}

		err := k8sClient.Create(ctx, ns)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		namespace = ns.Name
	})

	ginkgo.DescribeTable("rejects a database name outside the pattern",
		func(ctx ginkgo.SpecContext, database string) {
			pgdb := newPostgresDatabase(namespace, "invalid", "admin")

			pgdb.Spec.Database = database

			err := k8sClient.Create(ctx, pgdb)

			expectInvalidDatabase(err)
		},
		ginkgo.Entry("an upper-case letter", "appDb"),
		ginkgo.Entry("a leading digit", "1app_db"),
	)

	ginkgo.It("rejects a change of database", func(ctx ginkgo.SpecContext) {
		pgdb := newPostgresDatabase(namespace, "immutable", "admin")

		err := k8sClient.Create(ctx, pgdb)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		base := pgdb.DeepCopy()

		pgdb.Spec.Database = "other_db"

		err = k8sClient.Patch(ctx, pgdb, client.MergeFrom(base))

		expectInvalidDatabase(err)
	})
})

func expectInvalidDatabase(err error) {
	gomega.Expect(apierrors.IsInvalid(err)).To(gomega.BeTrue(), "got: %v", err)
	gomega.Expect(err.Error()).To(gomega.ContainSubstring("spec.database"))
}
