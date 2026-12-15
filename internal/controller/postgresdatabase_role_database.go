package controller

import (
	"context"
	"errors"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
	"github.com/yaroslav-koval/postgres-database-operator/internal/postgres"
)

func (r *PostgresDatabaseReconciler) reconcileRoleAndDatabase(ctx context.Context, logger logr.Logger, pgdb *dbv1alpha1.PostgresDatabase, adminURL string, creds DBCredentials) error {
	pg, err := r.postgresConnect(ctx, pgdb, adminURL, dbv1alpha1.ActionProvision)
	if err != nil {
		return err
	}
	defer pg.Close()

	role := pgdb.Spec.Database
	database := pgdb.Spec.Database
	owner := constructOwnerFromPGDB(pgdb)

	roleCreated, err := pg.ReconcileRole(ctx, role, creds.password, owner)
	if err != nil {
		if errors.Is(err, postgres.ErrNotOwned) {
			r.Recorder.Eventf(pgdb, nil, corev1.EventTypeWarning,
				dbv1alpha1.EventReasonAnotherRoleOwner, dbv1alpha1.ActionProvision,
				"DB role %q belongs to another owner: %s", role, err)

			return reconcile.TerminalError(err)
		}

		r.Recorder.Eventf(pgdb, nil, corev1.EventTypeWarning,
			dbv1alpha1.EventReasonRoleCreateFailed, dbv1alpha1.ActionProvision,
			"DB role %q creation failed: %s", role, err)

		return err
	}

	logger.Info("Role is ready", "role", role, "created", roleCreated)

	if roleCreated {
		r.Recorder.Eventf(pgdb, nil, corev1.EventTypeNormal,
			dbv1alpha1.EventReasonRoleCreated, dbv1alpha1.ActionProvision,
			"DB role created %q", role)
	}

	dbReconciliationResult, err := pg.ReconcileDatabase(ctx, database, role, owner)
	if err != nil {
		if errors.Is(err, postgres.ErrNotOwned) {
			r.Recorder.Eventf(pgdb, nil, corev1.EventTypeWarning,
				dbv1alpha1.EventReasonAnotherDatabaseOwner, dbv1alpha1.ActionProvision,
				"Database %q belongs to another owner: %s", database, err)

			return reconcile.TerminalError(err)
		}

		r.Recorder.Eventf(pgdb, nil, corev1.EventTypeWarning,
			dbv1alpha1.EventReasonDatabaseCreateFailed, dbv1alpha1.ActionProvision,
			"Database %q creation failed: %s", database, err)

		return err
	}

	logger.Info("Database is ready", "database", database,
		"created", dbReconciliationResult.Created, "markAdded", dbReconciliationResult.MarkAdded)

	if dbReconciliationResult.Created {
		r.Recorder.Eventf(pgdb, nil, corev1.EventTypeNormal,
			dbv1alpha1.EventReasonDatabaseCreated, dbv1alpha1.ActionProvision,
			"Database created %q", database)
	}

	err = postgres.VerifyLogin(ctx, creds.connectionURL)
	if err != nil {
		if errors.Is(err, postgres.ErrPasswordMismatch) {
			r.Recorder.Eventf(pgdb, nil, corev1.EventTypeWarning,
				dbv1alpha1.EventReasonPasswordMismatch, dbv1alpha1.ActionVerifyLogin,
				"Login failed: %s", err.Error())

			return reconcile.TerminalError(err)
		}

		return err
	}

	logger.Info("Login is verified", "role", role)

	return nil
}
