package testpostgres

import (
	"context"
	"crypto/rand"
	"fmt"
	"strings"

	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
)

const (
	image        = "postgres:17"
	suffixLength = 8
)

type Server struct {
	container *tcpostgres.PostgresContainer
	adminURL  string
}

func Start(ctx context.Context) (*Server, error) {
	container, err := tcpostgres.Run(ctx, image,
		tcpostgres.WithUsername("postgres"),
		tcpostgres.WithPassword("test"),
		tcpostgres.WithDatabase("postgres"),
		tcpostgres.BasicWaitStrategies(),
	)
	if err != nil {
		_ = testcontainers.TerminateContainer(container)

		return nil, fmt.Errorf("start postgres container: %w", err)
	}

	adminURL, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		_ = testcontainers.TerminateContainer(container)

		return nil, fmt.Errorf("read postgres connection string: %w", err)
	}

	return &Server{container: container, adminURL: adminURL}, nil
}

func (s *Server) AdminURL() string {
	return s.adminURL
}

func (s *Server) Shutdown(ctx context.Context) error {
	return testcontainers.TerminateContainer(s.container, testcontainers.StopContext(ctx))
}

func UniqueName(prefix string) string {
	return prefix + "_" + strings.ToLower(rand.Text()[:suffixLength])
}
