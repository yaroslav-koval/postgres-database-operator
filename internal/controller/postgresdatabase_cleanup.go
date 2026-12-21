package controller

import (
	"context"
	"errors"
	"fmt"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
	"github.com/yaroslav-koval/postgres-database-operator/internal/postgres"
)

func (r *PostgresDatabaseReconciler) cleanupAndRemoveFinalizer(
	ctx context.Context, logger logr.Logger, pgdb *dbv1alpha1.PostgresDatabase, secretName string,
) error {
	if !controllerutil.ContainsFinalizer(pgdb, finalizerName) {
		logger.Info("Resource didn't have a finalizer")

		return nil
	}

	if err := r.cleanupResources(ctx, logger, pgdb, secretName); err != nil {
		return err
	}

	if err := r.cleanupAdminSecretFinalizers(ctx, logger, pgdb, ""); err != nil {
		return err
	}

	controllerutil.RemoveFinalizer(pgdb, finalizerName)

	if err := r.Update(ctx, pgdb); err != nil {
		return err
	}

	logger.Info("Finalizer is removed")

	return nil
}

func (r *PostgresDatabaseReconciler) reconcileFinalizer(
	ctx context.Context, logger logr.Logger, pgdb *dbv1alpha1.PostgresDatabase,
) error {
	if controllerutil.ContainsFinalizer(pgdb, finalizerName) {
		return nil
	}

	controllerutil.AddFinalizer(pgdb, finalizerName)

	if err := r.Update(ctx, pgdb); err != nil {
		return err
	}

	logger.Info("Finalizer is added")

	return nil
}

func (r *PostgresDatabaseReconciler) cleanupResources(ctx context.Context, logger logr.Logger, pgdb *dbv1alpha1.PostgresDatabase, secretName string) error {
	switch pgdb.Spec.DeletionPolicy {
	case dbv1alpha1.DeletionPolicyRetain:
		return r.cleanupWithRetention(ctx, logger, pgdb, secretName)

	case dbv1alpha1.DeletionPolicyDelete:
		return r.cleanupWithDeletion(ctx, logger, pgdb)

	default:
		r.Recorder.Eventf(pgdb, nil, corev1.EventTypeWarning,
			dbv1alpha1.EventReasonUnknownDeletionPolicy, dbv1alpha1.ActionCleanup,
			"Unknown deletion policy %q", pgdb.Spec.DeletionPolicy)

		return reconcile.TerminalError(fmt.Errorf("%w: %q", errUnexpectedDeletionPolicy, pgdb.Spec.DeletionPolicy))
	}
}

func (r *PostgresDatabaseReconciler) cleanupWithRetention(ctx context.Context, logger logr.Logger, pgdb *dbv1alpha1.PostgresDatabase, secretName string) error {
	logger.Info("DB and role retained",
		"deletionPolicy", pgdb.Spec.DeletionPolicy,
		"database", pgdb.Spec.Database)

	r.Recorder.Eventf(pgdb, nil, corev1.EventTypeNormal,
		dbv1alpha1.EventReasonDBRetained, dbv1alpha1.ActionCleanup,
		"Database %q and role %q retained", pgdb.Spec.Database, pgdb.Spec.Database)

	secret := &corev1.Secret{}

	err := r.Get(ctx, types.NamespacedName{
		Namespace: pgdb.Namespace,
		Name:      secretName,
	}, secret)
	if err != nil {
		if apierrors.IsNotFound(err) {
			r.Recorder.Eventf(pgdb, nil, corev1.EventTypeWarning,
				dbv1alpha1.EventReasonSecretNotFound, dbv1alpha1.ActionCleanup,
				"Secret %q not found. Possible reason: deleted outside the operator", secretName)

			return nil
		}

		return err
	}

	hasRef := controllerutil.HasControllerReference(secret)

	if hasRef {
		if err = controllerutil.RemoveControllerReference(pgdb, secret, r.Scheme); err != nil {
			return err
		}

		if err = r.Update(ctx, secret); err != nil {
			return err
		}
	}

	logger.Info("Secret retained",
		"secret", secretName)

	r.Recorder.Eventf(pgdb, secret, corev1.EventTypeNormal,
		dbv1alpha1.EventReasonSecretRetained, dbv1alpha1.ActionCleanup,
		"Secret %q retained", secretName)

	return nil
}

func (r *PostgresDatabaseReconciler) cleanupWithDeletion(ctx context.Context, logger logr.Logger, pgdb *dbv1alpha1.PostgresDatabase) error {
	adminURL, err := r.getAdminURL(ctx, logger, pgdb, dbv1alpha1.ActionCleanup)
	if err != nil {
		return err
	}

	pg, err := r.postgresConnect(ctx, pgdb, adminURL, dbv1alpha1.ActionCleanup)
	if err != nil {
		return err
	}
	defer pg.Close()

	role := pgdb.Spec.Database
	database := pgdb.Spec.Database
	owner := constructOwnerFromPGDB(pgdb)

	// not owned object shouldn't block resource deletion.
	databaseDropped, err := pg.CleanupDatabase(ctx, database, role, owner)

	switch {
	case errors.Is(err, postgres.ErrNotOwned):
		logger.Info("Database drop skipped", "reason", err.Error())

		r.Recorder.Eventf(pgdb, nil, corev1.EventTypeNormal,
			dbv1alpha1.EventReasonDatabaseDropSkipped, dbv1alpha1.ActionCleanup,
			"Database %q drop skipped: %s", pgdb.Spec.Database, postgres.ErrNotOwned.Error())

	case err != nil:
		r.Recorder.Eventf(pgdb, nil, corev1.EventTypeWarning,
			dbv1alpha1.EventReasonDatabaseDropFailed, dbv1alpha1.ActionCleanup,
			"Database %q drop failed: %s", pgdb.Spec.Database, err.Error())

		return err

	default:
		logger.Info("Database cleanup finished", "database", database, "dropped", databaseDropped)

		if databaseDropped {
			r.Recorder.Eventf(pgdb, nil, corev1.EventTypeNormal,
				dbv1alpha1.EventReasonDatabaseDropped, dbv1alpha1.ActionCleanup,
				"Database %q dropped", pgdb.Spec.Database)
		}
	}

	roleDropped, err := pg.CleanupRole(ctx, role, owner)

	switch {
	case errors.Is(err, postgres.ErrNotOwned):
		logger.Info("Role drop skipped", "reason", err.Error())

		r.Recorder.Eventf(pgdb, nil, corev1.EventTypeNormal,
			dbv1alpha1.EventReasonRoleDropSkipped, dbv1alpha1.ActionCleanup,
			"DB role %q drop skipped: %s", pgdb.Spec.Database, postgres.ErrNotOwned.Error())

	case err != nil:
		r.Recorder.Eventf(pgdb, nil, corev1.EventTypeWarning,
			dbv1alpha1.EventReasonRoleDropFailed, dbv1alpha1.ActionCleanup,
			"DB role %q drop failed: %s", pgdb.Spec.Database, err.Error())

		return err

	default:
		logger.Info("Role cleanup finished", "role", role, "dropped", roleDropped)

		if roleDropped {
			r.Recorder.Eventf(pgdb, nil, corev1.EventTypeNormal,
				dbv1alpha1.EventReasonRoleDropped, dbv1alpha1.ActionCleanup,
				"DB role %q dropped", pgdb.Spec.Database)
		}
	}

	return nil
}
