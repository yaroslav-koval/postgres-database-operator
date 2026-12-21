//go:build e2e

package e2e_test

import (
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
)

var _ = ginkgo.Describe("Operator down", ginkgo.Serial, func() {
	ginkgo.It("catches up on a create and a delete made while the operator was down", func(ctx ginkgo.SpecContext) {
		namespace := createNamespace(ctx)
		copyAdminSecret(ctx, namespace)

		deleted := createPostgresDatabase(ctx, namespace, dbv1alpha1.DeletionPolicyDelete)

		restoreOperatorAfterTest()
		scaleOperator(ctx, 0)

		err := k8sClient.Delete(ctx, deleted)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		created := createPostgresDatabaseWithoutWait(ctx, namespace, dbv1alpha1.DeletionPolicyDelete)

		restoreOperatorAfterTest()

		err = k8sClient.Get(ctx, client.ObjectKeyFromObject(deleted), deleted)

		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(deleted.DeletionTimestamp).NotTo(gomega.BeNil(),
			"the finalizer must keep the deleted PostgresDatabase while the operator is down")

		err = k8sClient.Get(ctx, client.ObjectKeyFromObject(created), created)

		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(created.Finalizers).To(gomega.BeEmpty(),
			"nobody may reconcile the new PostgresDatabase while the operator is down")

		scaleOperator(ctx, 1)

		gomega.Eventually(ctx, func(g gomega.Gomega) {
			getErr := k8sClient.Get(ctx, client.ObjectKeyFromObject(deleted), deleted)
			g.Expect(apierrors.IsNotFound(getErr)).To(gomega.BeTrue())
		}).Should(gomega.Succeed(), "the delete made during the downtime must be finished after the start")

		gomega.Eventually(ctx, func(g gomega.Gomega) {
			getErr := k8sClient.Get(ctx, client.ObjectKeyFromObject(created), created)
			g.Expect(getErr).NotTo(gomega.HaveOccurred())

			ready := meta.IsStatusConditionTrue(created.Status.Conditions, dbv1alpha1.ConditionReady)
			g.Expect(ready).To(gomega.BeTrue())
		}).Should(gomega.Succeed(), "the create made during the downtime must be provisioned after the start")
	})
})
