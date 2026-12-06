package controller

import (
	"errors"
	"fmt"
	"testing"

	"github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
	"github.com/yaroslav-koval/postgres-database-operator/internal/postgres"
)

func TestConditionReason(t *testing.T) {
	t.Parallel()

	secretNotFound := apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, "postgres-admin")

	cases := []struct {
		name string
		err  error
		want string
	}{
		{"admin secret not found", errAdminSecretNotFound, dbv1alpha1.ReasonAdminSecretNotFound},
		{"secret key not found", errSecretKeyNotFound, dbv1alpha1.ReasonIncorrectResource},
		{"invalid admin URL", errInvalidAdminURL, dbv1alpha1.ReasonIncorrectResource},
		{"incorrect secret key", errIncorrectSecretKey, dbv1alpha1.ReasonIncorrectResource},
		{"admin server changed", errAdminServerChanged, dbv1alpha1.ReasonIncorrectResource},
		{"postgres invalid URL", postgres.ErrInvalidURL, dbv1alpha1.ReasonIncorrectResource},
		{"postgres connect", postgres.ErrConnect, dbv1alpha1.ReasonPostgresConnection},
		{"postgres not owned", postgres.ErrNotOwned, dbv1alpha1.ReasonIncorrectResource},
		{"postgres password mismatch", postgres.ErrPasswordMismatch, dbv1alpha1.ReasonIncorrectResource},
		{
			"wrapped mapped error",
			fmt.Errorf("reconcile role: %w", postgres.ErrConnect),
			dbv1alpha1.ReasonPostgresConnection,
		},
		{
			"terminal error",
			reconcile.TerminalError(postgres.ErrNotOwned),
			dbv1alpha1.ReasonIncorrectResource,
		},
		{
			"admin secret not found with the API error",
			fmt.Errorf("%w: %w", errAdminSecretNotFound, secretNotFound),
			dbv1alpha1.ReasonAdminSecretNotFound,
		},
		{"unknown error", errors.New("update failed"), dbv1alpha1.ReasonReconcileFailed},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			g := gomega.NewWithT(t)

			got := conditionReason(tc.err)

			g.Expect(got).To(gomega.Equal(tc.want))
		})
	}
}
