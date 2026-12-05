package postgres_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/yaroslav-koval/postgres-database-operator/internal/testpostgres"
)

const serverTimeout = 2 * time.Minute

var server *testpostgres.Server

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	if err := startServer(); err != nil {
		fmt.Fprintln(os.Stderr, err)

		return 1
	}

	defer stopServer()

	return m.Run()
}

func startServer() error {
	ctx, cancel := context.WithTimeout(context.Background(), serverTimeout)

	defer cancel()

	var err error

	server, err = testpostgres.Start(ctx)

	return err
}

func stopServer() {
	ctx, cancel := context.WithTimeout(context.Background(), serverTimeout)

	defer cancel()

	_ = server.Shutdown(ctx)
}
