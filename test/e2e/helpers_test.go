//go:build e2e

package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	curlImage         = "curlimages/curl:8.11.1"
	metricsService    = "postgres-database-operator-controller-manager-metrics-service"
	metricsURL        = "https://" + metricsService + "." + operatorNamespace + ".svc:8443/metrics"
	metricsReaderRole = "postgres-database-operator-metrics-reader"
	tokenFile         = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	curlPodName       = "curl"
	curlBase          = `curl -sk -o /dev/null -w '%{http_code}' `
)

func getOperatorPod(ctx context.Context) (*corev1.Pod, error) {
	pods := &corev1.PodList{}

	err := k8sClient.List(ctx, pods,
		client.InNamespace(operatorNamespace),
		client.MatchingLabels{"control-plane": "controller-manager"})
	if err != nil {
		return nil, fmt.Errorf("list operator Pods: %w", err)
	}

	if len(pods.Items) == 0 {
		return nil, errors.New("no operator Pod found")
	}

	return &pods.Items[0], nil
}

func podReady(pod *corev1.Pod) bool {
	return slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
	})
}

func podLog(ctx context.Context, namespace, name string) (string, error) {
	raw, err := clientset.CoreV1().Pods(namespace).GetLogs(name, &corev1.PodLogOptions{}).DoRaw(ctx)
	if err != nil {
		return "", fmt.Errorf("get log of Pod %s/%s: %w", namespace, name, err)
	}

	return string(raw), nil
}

func createNamespace(ctx context.Context) string {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "e2e-"}}

	err := k8sClient.Create(ctx, ns)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	deleteAfterTest(ns)

	testNamespaces = append(testNamespaces, ns.Name)

	return ns.Name
}

func createServiceAccount(ctx context.Context, namespace string) string {
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "metrics-client", Namespace: namespace}}

	err := k8sClient.Create(ctx, sa)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	return sa.Name
}

func bindMetricsReader(ctx context.Context, namespace, serviceAccount string) {
	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "e2e-metrics-reader-"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: metricsReaderRole},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: serviceAccount, Namespace: namespace}},
	}

	err := k8sClient.Create(ctx, binding)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	deleteAfterTest(binding)
}

func deleteAfterTest(obj client.Object) {
	ginkgo.DeferCleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)

		defer cancel()

		err := k8sClient.Delete(ctx, obj)
		gomega.Expect(client.IgnoreNotFound(err)).NotTo(gomega.HaveOccurred())
	})
}

func metricsHTTPCode(ctx context.Context, namespace, serviceAccount string, withToken bool) string {
	script := curlBase + metricsURL

	if withToken {
		script = curlBase + `-H "Authorization: Bearer $(cat ` + tokenFile + `)" ` + metricsURL
	}

	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: curlPodName, Namespace: namespace},
		Spec: corev1.PodSpec{
			RestartPolicy:      corev1.RestartPolicyNever,
			ServiceAccountName: serviceAccount,
			Containers: []corev1.Container{{
				Name:    "curl",
				Image:   curlImage,
				Command: []string{"sh", "-c", script},
			}},
		},
	}

	err := k8sClient.Create(ctx, pod)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	gomega.Eventually(ctx, func(g gomega.Gomega) {
		getErr := k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), pod)
		g.Expect(getErr).NotTo(gomega.HaveOccurred())
		g.Expect(pod.Status.Phase).To(gomega.BeElementOf(corev1.PodSucceeded, corev1.PodFailed))
	}).Should(gomega.Succeed())

	code, err := podLog(ctx, pod.Namespace, pod.Name)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	return code
}
