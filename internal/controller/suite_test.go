/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
	"github.com/yaroslav-koval/postgres-database-operator/internal/controller"
	"github.com/yaroslav-koval/postgres-database-operator/internal/testpostgres"
	// +kubebuilder:scaffold:imports
)

const postgresTimeout = 2 * time.Minute

type suiteConfig struct {
	Kubeconfig []byte `json:"kubeconfig"`
	AdminURL   string `json:"adminURL"`
}

var (
	suiteCtx, cancel = context.WithCancel(context.Background())
	testEnv          *envtest.Environment
	postgresServer   *testpostgres.Server
	k8sClient        client.Client
	postgresAdminURL string
)

func TestControllers(t *testing.T) {
	gomega.EnforceDefaultTimeoutsWhenUsingContexts()

	t.Parallel()

	gomega.RegisterFailHandler(ginkgo.Fail)

	ginkgo.RunSpecs(t, "Controller Suite")
}

var _ = ginkgo.SynchronizedBeforeSuite(func() []byte {
	logf.SetLogger(zap.New(zap.WriteTo(ginkgo.GinkgoWriter), zap.UseDevMode(true)))

	ginkgo.By("bootstrapping test environment")

	cfg := startTestEnv()

	ginkgo.By("starting the manager")

	startManager(cfg, newScheme())

	user, err := testEnv.AddUser(envtest.User{Name: "suite-admin", Groups: []string{"system:masters"}}, nil)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	kubeconfig, err := user.KubeConfig()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	ginkgo.By("starting Postgres")

	startPostgres()

	data, err := json.Marshal(suiteConfig{Kubeconfig: kubeconfig, AdminURL: postgresServer.AdminURL()})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	return data
}, func(data []byte) {
	var config suiteConfig

	err := json.Unmarshal(data, &config)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	postgresAdminURL = config.AdminURL

	cfg, err := clientcmd.RESTConfigFromKubeConfig(config.Kubeconfig)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	k8sClient, err = client.New(cfg, client.Options{Scheme: newScheme()})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
})

var _ = ginkgo.SynchronizedAfterSuite(func() {}, func() {
	ginkgo.By("tearing down the test environment")
	cancel()

	err := testEnv.Stop()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	ginkgo.By("stopping Postgres")

	stopPostgres()
})

func newScheme() *runtime.Scheme {
	scheme := runtime.NewScheme()

	err := clientgoscheme.AddToScheme(scheme)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	err = dbv1alpha1.AddToScheme(scheme)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	// +kubebuilder:scaffold:scheme

	return scheme
}

func startTestEnv() *rest.Config {
	testEnv = &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
	}

	binaryDir := getFirstFoundEnvTestBinaryDir()

	if binaryDir != "" {
		testEnv.BinaryAssetsDirectory = binaryDir
	}

	cfg, err := testEnv.Start()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(cfg).NotTo(gomega.BeNil())

	return cfg
}

func getFirstFoundEnvTestBinaryDir() string {
	basePath := filepath.Join("..", "..", "bin", "k8s")

	entries, err := os.ReadDir(basePath)
	if err != nil {
		logf.Log.Error(err, "Failed to read directory", "path", basePath)

		return ""
	}

	for _, entry := range entries {
		if entry.IsDir() {
			return filepath.Join(basePath, entry.Name())
		}
	}

	return ""
}

func startManager(cfg *rest.Config, scheme *runtime.Scheme) {
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
		Cache:   controller.CacheOptions(),
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	err = (&controller.PostgresDatabaseReconciler{
		Client:   mgr.GetClient(),
		Scheme:   mgr.GetScheme(),
		Recorder: mgr.GetEventRecorder("postgresdatabase-controller"),
	}).SetupWithManager(mgr)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	go func() {
		defer ginkgo.GinkgoRecover()

		startErr := mgr.Start(suiteCtx)
		gomega.Expect(startErr).NotTo(gomega.HaveOccurred())
	}()
}

func startPostgres() {
	ctx, cancelStart := context.WithTimeout(context.Background(), postgresTimeout)

	defer cancelStart()

	var err error

	postgresServer, err = testpostgres.Start(ctx)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

func stopPostgres() {
	ctx, cancelStop := context.WithTimeout(context.Background(), postgresTimeout)

	defer cancelStop()

	err := postgresServer.Shutdown(ctx)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}
