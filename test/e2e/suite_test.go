//go:build e2e

package e2e_test

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
)

const (
	operatorNamespace = "postgres-database-operator-system"
	cleanupTimeout    = 30 * time.Second
)

var (
	k8sClient      client.Client
	clientset      kubernetes.Interface
	testNamespaces []string
)

func TestE2E(t *testing.T) {
	gomega.EnforceDefaultTimeoutsWhenUsingContexts()
	gomega.SetDefaultEventuallyTimeout(time.Minute)
	gomega.SetDefaultEventuallyPollingInterval(250 * time.Millisecond)

	t.Parallel()

	gomega.RegisterFailHandler(ginkgo.Fail)

	ginkgo.RunSpecs(t, "E2E Suite")
}

var _ = ginkgo.BeforeSuite(func() {
	kubeconfig := filepath.Join("..", "..", "bin", "e2e.kubeconfig")

	cfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	scheme := addResourcesToScheme()

	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	clientset, err = kubernetes.NewForConfig(cfg)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
})

func addResourcesToScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()

	err := clientgoscheme.AddToScheme(scheme)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	err = dbv1alpha1.AddToScheme(scheme)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	return scheme
}

var _ = ginkgo.BeforeEach(func() {
	// the cleanup is needed for parallel and non-parallel tests.
	// Parallel ginkgo tests still may run sequential tests.
	testNamespaces = nil
})

var _ = ginkgo.JustAfterEach(func(ctx ginkgo.SpecContext) {
	if ginkgo.CurrentSpecReport().Failed() {
		printOperatorDiagnostics(ctx)
	}
})

func printOperatorDiagnostics(ctx context.Context) {
	writeOperatorLog(ctx)
	writeEvents(ctx)
}

func writeOperatorLog(ctx context.Context) {
	pod, err := getOperatorPod(ctx)
	if err != nil {
		fmt.Fprintf(ginkgo.GinkgoWriter, "Could not get the operator Pod: %v\n", err)

		return
	}

	log, err := podLog(ctx, pod.Namespace, pod.Name)
	if err != nil {
		fmt.Fprintf(ginkgo.GinkgoWriter, "Could not get the operator Pod log: %v\n", err)

		return
	}

	fmt.Fprintf(ginkgo.GinkgoWriter, "Operator Pod log:\n%s\n", log)
}

func writeEvents(ctx context.Context) {
	events := []corev1.Event{}

	for _, namespace := range append([]string{operatorNamespace}, testNamespaces...) {
		list := &corev1.EventList{}

		err := k8sClient.List(ctx, list, client.InNamespace(namespace))
		if err != nil {
			fmt.Fprintf(ginkgo.GinkgoWriter, "Could not list events in %s: %v\n", namespace, err)

			return
		}

		events = append(events, list.Items...)
	}

	slices.SortFunc(events, func(a, b corev1.Event) int {
		return eventTime(a).Compare(eventTime(b))
	})

	fmt.Fprintln(ginkgo.GinkgoWriter, "Events:")

	for _, event := range events {
		object := event.InvolvedObject

		fmt.Fprintf(ginkgo.GinkgoWriter, "%s %s %s %s/%s %s: %s\n",
			eventTime(event).Format(time.TimeOnly), event.Type, event.Namespace,
			object.Kind, object.Name, event.Reason, event.Message)
	}
}

func eventTime(event corev1.Event) time.Time {
	if !event.LastTimestamp.IsZero() {
		return event.LastTimestamp.Time
	}

	if !event.EventTime.IsZero() {
		return event.EventTime.Time
	}

	return event.CreationTimestamp.Time
}
