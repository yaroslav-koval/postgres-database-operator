package postgres

import (
	"errors"
	"testing"
)

func TestSameServer(t *testing.T) {
	cases := []struct {
		name string
		a    string
		b    string
		want bool
	}{
		{"same host and port", "postgres://a:b@db.local:5432/postgres", "postgres://c:d@db.local:5432/app", true},
		{"default port equals 5432", "postgres://a:b@db.local/postgres", "postgres://c:d@db.local:5432/app", true},
		{"default sslmode", "postgres://a:b@db.local/postgres", "postgres://c:d@db.local/app", true},
		{"host case and trailing dot", "postgres://a:b@DB.local./postgres?sslmode=disable", "postgres://c:d@db.local/app?sslmode=disable", true},
		{"another host", "postgres://a:b@other.local:5432/postgres", "postgres://c:d@db.local:5432/app", false},
		{"another port", "postgres://a:b@db.local:5433/postgres", "postgres://c:d@db.local:5432/app", false},
		{"host in query parameter", "postgres://a:b@db.local/postgres?host=other.local", "postgres://c:d@db.local/app", false},
		{"several hosts", "postgres://a:b@db.local,other.local/postgres", "postgres://c:d@db.local/app", false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := SameServer(tc.a, tc.b)
			if err != nil {
				t.Fatalf("SameServer() error = %v", err)
			}

			if got != tc.want {
				t.Fatalf("SameServer() = %v, want %v", got, tc.want)
			}
		})
	}

	if _, err := SameServer("postgres://a:b@db.local:notaport/x", "postgres://c:d@db.local/app"); !errors.Is(err, ErrInvalidURL) {
		t.Fatalf("SameServer() error = %v, want ErrInvalidURL", err)
	}
}
