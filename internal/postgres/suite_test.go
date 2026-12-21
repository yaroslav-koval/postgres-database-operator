package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	"github.com/yaroslav-koval/postgres-database-operator/internal/testpostgres"
)

const serverTimeout = 2 * time.Minute

var (
	postgresServer   *testpostgres.Server
	postgresAdminURL string
)

func TestPostgres(t *testing.T) {
	gomega.EnforceDefaultTimeoutsWhenUsingContexts()

	t.Parallel()

	gomega.RegisterFailHandler(ginkgo.Fail)

	ginkgo.RunSpecs(t, "Postgres Suite")
}

var _ = ginkgo.SynchronizedBeforeSuite(func() []byte {
	ginkgo.By("starting Postgres")

	startPostgres()

	return []byte(postgresServer.AdminURL())
}, func(data []byte) {
	postgresAdminURL = string(data)
})

var _ = ginkgo.SynchronizedAfterSuite(func() {}, func() {
	ginkgo.By("stopping Postgres")

	stopPostgres()
})

func startPostgres() {
	ctx, cancel := context.WithTimeout(context.Background(), serverTimeout)

	defer cancel()

	var err error

	postgresServer, err = testpostgres.Start(ctx)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}

func stopPostgres() {
	ctx, cancel := context.WithTimeout(context.Background(), serverTimeout)

	defer cancel()

	err := postgresServer.Shutdown(ctx)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
}
