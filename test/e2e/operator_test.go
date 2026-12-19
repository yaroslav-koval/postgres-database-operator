//go:build e2e

package e2e_test

import (
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var _ = ginkgo.Describe("Operator", func() {
	ginkgo.It("becomes Ready in the restricted namespace", func(ctx ginkgo.SpecContext) {
		ns := &corev1.Namespace{}

		err := k8sClient.Get(ctx, client.ObjectKey{Name: operatorNamespace}, ns)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(ns.Labels).To(gomega.HaveKeyWithValue("pod-security.kubernetes.io/enforce", "restricted"))

		gomega.Eventually(ctx, func(g gomega.Gomega) {
			pod, podErr := getOperatorPod(ctx)
			g.Expect(podErr).NotTo(gomega.HaveOccurred())
			g.Expect(podReady(pod)).To(gomega.BeTrue())
		}).Should(gomega.Succeed())
	})

	ginkgo.It("serves metrics to a ServiceAccount bound to the metrics reader role", func(ctx ginkgo.SpecContext) {
		namespace := createNamespace(ctx)
		serviceAccount := createServiceAccount(ctx, namespace)
		bindMetricsReader(ctx, namespace, serviceAccount)

		code := metricsHTTPCode(ctx, namespace, serviceAccount, true)

		gomega.Expect(code).To(gomega.Equal("200"))
	})

	ginkgo.It("rejects a metrics request without a token", func(ctx ginkgo.SpecContext) {
		namespace := createNamespace(ctx)
		serviceAccount := createServiceAccount(ctx, namespace)

		code := metricsHTTPCode(ctx, namespace, serviceAccount, false)

		gomega.Expect(code).To(gomega.Equal("401"))
	})
})
