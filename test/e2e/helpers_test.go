//go:build e2e

package e2e_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/util/rand"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
)

const (
	curlImage         = "curlimages/curl:8.11.1"
	metricsService    = "postgres-database-operator-controller-manager-metrics-service"
	metricsURL        = "https://" + metricsService + "." + operatorNamespace + ".svc:8443/metrics"
	metricsReaderRole = "postgres-database-operator-metrics-reader"
	tokenFile         = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	curlPodName       = "curl"
	curlBase          = `curl -sk -o /dev/null -w '%{http_code}' `

	psqlScript           = `psql "$DATABASE_URL" -c "select 1"`
	psqlImage            = "postgres:17"
	adminSecretName      = "postgres-admin"
	adminSecretNamespace = "default"

	operatorDeployment   = "postgres-database-operator-controller-manager"
	operatorStartTimeout = 2 * time.Minute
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
	ns := &corev1.Namespace{GenerateName: "e2e-"}

	err := k8sClient.Create(ctx, ns)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	deleteAfterTest(ns)

	testNamespaces = append(testNamespaces, ns.Name)

	return ns.Name
}

func createServiceAccount(ctx context.Context, namespace string) string {
	sa := &corev1.ServiceAccount{Name: "metrics-client", Namespace: namespace}

	err := k8sClient.Create(ctx, sa)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	return sa.Name
}

func bindMetricsReader(ctx context.Context, namespace, serviceAccount string) {
	binding := &rbacv1.ClusterRoleBinding{
		GenerateName: "e2e-metrics-reader-",
		RoleRef:      rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: metricsReaderRole},
		Subjects:     []rbacv1.Subject{{Kind: rbacv1.ServiceAccountKind, Name: serviceAccount, Namespace: namespace}},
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
		Name:      curlPodName,
		Namespace: namespace,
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

func copyAdminSecret(ctx context.Context, namespace string) {
	source := &corev1.Secret{}

	err := k8sClient.Get(ctx, client.ObjectKey{Namespace: adminSecretNamespace, Name: adminSecretName}, source)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	secret := &corev1.Secret{
		Name:      adminSecretName,
		Namespace: namespace,
		Labels:    map[string]string{dbv1alpha1.WatchedLabel: dbv1alpha1.WatchedValue},
		Data:      source.Data,
	}

	err = k8sClient.Create(ctx, secret)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

func createPostgresDatabase(
	ctx context.Context, namespace string, policy dbv1alpha1.DeletionPolicy,
) *dbv1alpha1.PostgresDatabase {
	pgdb := createPostgresDatabaseWithoutWait(ctx, namespace, policy)

	waitPostgresDatabaseReady(ctx, pgdb)

	return pgdb
}

func createPostgresDatabaseWithoutWait(
	ctx context.Context, namespace string, policy dbv1alpha1.DeletionPolicy,
) *dbv1alpha1.PostgresDatabase {
	pgdb := &dbv1alpha1.PostgresDatabase{
		GenerateName: "app-",
		Namespace:    namespace,
		Spec: dbv1alpha1.PostgresDatabaseSpec{
			Database:       "e2e_" + rand.String(8),
			DeletionPolicy: policy,
			External: dbv1alpha1.ExternalSpec{
				AdminSecretRef: dbv1alpha1.SecretKeyRef{Name: adminSecretName, Key: "url"},
			},
		},
	}

	err := k8sClient.Create(ctx, pgdb)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	deleteAndWaitGoneAfterTest(pgdb)

	return pgdb
}

func waitPostgresDatabaseReady(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase) {
	gomega.Eventually(ctx, func(g gomega.Gomega) {
		getErr := k8sClient.Get(ctx, client.ObjectKeyFromObject(pgdb), pgdb)
		g.Expect(getErr).NotTo(gomega.HaveOccurred())
		g.Expect(meta.IsStatusConditionTrue(pgdb.Status.Conditions, dbv1alpha1.ConditionReady)).To(gomega.BeTrue())
	}).Should(gomega.Succeed())
}

func deleteAndWaitGoneAfterTest(obj client.Object) {
	ginkgo.DeferCleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)

		defer cancel()

		err := k8sClient.Delete(ctx, obj)
		gomega.Expect(client.IgnoreNotFound(err)).NotTo(gomega.HaveOccurred())

		gomega.Eventually(ctx, func(g gomega.Gomega) {
			getErr := k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), obj)
			g.Expect(apierrors.IsNotFound(getErr)).To(gomega.BeTrue())
		}).Should(gomega.Succeed())
	})
}

func copyConnectionSecret(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase, namespace string) string {
	source := &corev1.Secret{}

	err := k8sClient.Get(ctx, client.ObjectKey{Namespace: pgdb.Namespace, Name: connectionSecretName(pgdb)}, source)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	secret := &corev1.Secret{
		Name:      connectionSecretName(pgdb) + "-copy",
		Namespace: namespace,
		Data:      source.Data,
	}

	err = k8sClient.Create(ctx, secret)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	return secret.Name
}

func connectionSecretName(pgdb *dbv1alpha1.PostgresDatabase) string {
	return pgdb.Name + "-connection"
}

func deletePostgresDatabase(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase) {
	err := k8sClient.Delete(ctx, pgdb)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	gomega.Eventually(ctx, func(g gomega.Gomega) {
		getErr := k8sClient.Get(ctx, client.ObjectKeyFromObject(pgdb), pgdb)
		g.Expect(apierrors.IsNotFound(getErr)).To(gomega.BeTrue())
	}).Should(gomega.Succeed())
}

func runPsql(ctx context.Context, namespace, secretName string) corev1.PodPhase {
	pod := &corev1.Pod{
		GenerateName: "psql-",
		Namespace:    namespace,
		Spec: corev1.PodSpec{
			RestartPolicy: corev1.RestartPolicyNever,
			Containers: []corev1.Container{{
				Name:    "psql",
				Image:   psqlImage,
				Command: []string{"sh", "-c", psqlScript},
				Env: []corev1.EnvVar{
					{
						Name: "DATABASE_URL",
						ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
							Name: secretName,
							Key:  "url",
						}},
					},
					{Name: "PGCONNECT_TIMEOUT", Value: "2"},
				},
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

	return pod.Status.Phase
}

func restoreOperatorAfterTest() {
	ginkgo.DeferCleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), operatorStartTimeout)

		defer cancel()

		scaleOperator(ctx, 1)
	})
}

func scaleOperator(ctx context.Context, replicas int32) {
	deployment := &appsv1.Deployment{}

	err := k8sClient.Get(ctx, client.ObjectKey{Namespace: operatorNamespace, Name: operatorDeployment}, deployment)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	deployment.Spec.Replicas = &replicas

	err = k8sClient.Update(ctx, deployment)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	gomega.Eventually(ctx, func(g gomega.Gomega) {
		pods := &corev1.PodList{}

		listErr := k8sClient.List(ctx, pods,
			client.InNamespace(operatorNamespace),
			client.MatchingLabels{"control-plane": "controller-manager"})
		g.Expect(listErr).NotTo(gomega.HaveOccurred())

		if replicas == 0 {
			g.Expect(pods.Items).To(gomega.BeEmpty(), "no operator Pod may exist after the scale to 0")

			return
		}

		g.Expect(pods.Items).To(gomega.HaveLen(1))
		g.Expect(podReady(&pods.Items[0])).To(gomega.BeTrue(),
			"operator Pod %s must be Ready", pods.Items[0].Name)
	}).Should(gomega.Succeed())
}

func deleteNamespace(ctx context.Context, name string) {
	err := k8sClient.Delete(ctx, &corev1.Namespace{Name: name})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

func waitNamespaceGone(ctx context.Context, name string) {
	gomega.Eventually(ctx, func(g gomega.Gomega) {
		getErr := k8sClient.Get(ctx, client.ObjectKey{Name: name}, &corev1.Namespace{})
		g.Expect(apierrors.IsNotFound(getErr)).To(gomega.BeTrue())
	}).Should(gomega.Succeed(), "namespace %s must be deleted", name)
}

func deleteSecretAndWaitGone(ctx context.Context, namespace, name string) {
	secret := &corev1.Secret{Name: name, Namespace: namespace}

	err := k8sClient.Delete(ctx, secret)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	gomega.Eventually(ctx, func(g gomega.Gomega) {
		getErr := k8sClient.Get(ctx, client.ObjectKeyFromObject(secret), secret)
		g.Expect(apierrors.IsNotFound(getErr)).To(gomega.BeTrue())
	}).Should(gomega.Succeed(), "Secret %s/%s must be deleted", namespace, name)
}

func removeFinalizer(ctx context.Context, obj client.Object, finalizer string) {
	gomega.Eventually(ctx, func(g gomega.Gomega) {
		getErr := k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), obj)
		if getErr != nil {
			g.Expect(apierrors.IsNotFound(getErr)).To(gomega.BeTrue())

			return
		}

		controllerutil.RemoveFinalizer(obj, finalizer)

		updateErr := k8sClient.Update(ctx, obj)
		if updateErr != nil {
			g.Expect(apierrors.IsNotFound(updateErr)).To(gomega.BeTrue())
		}
	}).Should(gomega.Succeed())
}

func namespaceCondition(
	namespace *corev1.Namespace, conditionType corev1.NamespaceConditionType,
) *corev1.NamespaceCondition {
	index := slices.IndexFunc(namespace.Status.Conditions, func(c corev1.NamespaceCondition) bool {
		return c.Type == conditionType
	})

	if index < 0 {
		return nil
	}

	return &namespace.Status.Conditions[index]
}
