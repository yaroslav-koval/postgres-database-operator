package postgres_test

import (
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	"github.com/yaroslav-koval/postgres-database-operator/internal/postgres"
)

var _ = ginkgo.Describe("SameServer", func() {
	ginkgo.DescribeTable("compares the servers of two URLs",
		func(a, b string, want bool) {
			got, err := postgres.SameServer(a, b)

			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(got).To(gomega.Equal(want))
		},
		ginkgo.Entry("same host and port",
			"postgres://a:b@db.local:5432/postgres", "postgres://c:d@db.local:5432/app", true),
		ginkgo.Entry("default port equals 5432",
			"postgres://a:b@db.local/postgres", "postgres://c:d@db.local:5432/app", true),
		ginkgo.Entry("default sslmode",
			"postgres://a:b@db.local/postgres", "postgres://c:d@db.local/app", true),
		ginkgo.Entry("host case and trailing dot",
			"postgres://a:b@DB.local./postgres?sslmode=disable", "postgres://c:d@db.local/app?sslmode=disable", true),
		ginkgo.Entry("another host",
			"postgres://a:b@other.local:5432/postgres", "postgres://c:d@db.local:5432/app", false),
		ginkgo.Entry("another port",
			"postgres://a:b@db.local:5433/postgres", "postgres://c:d@db.local:5432/app", false),
		ginkgo.Entry("host in query parameter",
			"postgres://a:b@db.local/postgres?host=other.local", "postgres://c:d@db.local/app", false),
		ginkgo.Entry("several hosts",
			"postgres://a:b@db.local,other.local/postgres", "postgres://c:d@db.local/app", false),
	)

	ginkgo.It("rejects an invalid URL", func() {
		_, err := postgres.SameServer("postgres://a:b@db.local:notaport/x", "postgres://c:d@db.local/app")

		gomega.Expect(err).To(gomega.MatchError(postgres.ErrInvalidURL))
	})
})
