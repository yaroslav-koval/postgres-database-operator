package controller

import (
	"context"
	"crypto/rand"
	"fmt"
	"net/url"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
	"github.com/yaroslav-koval/postgres-database-operator/internal/postgres"
)

func (r *PostgresDatabaseReconciler) reconcileAdminURL(ctx context.Context, logger logr.Logger, pgdb *dbv1alpha1.PostgresDatabase) (string, error) {
	secret, err := r.getAdminSecret(ctx, pgdb, dbv1alpha1.ActionProvision)
	if err != nil {
		return "", err
	}

	if err = r.reconcileAdminSecretFinalizer(ctx, logger, pgdb, secret); err != nil {
		return "", err
	}

	if err = r.cleanupAdminSecretFinalizers(ctx, logger, pgdb, secret.Name); err != nil {
		return "", err
	}

	return r.adminURLFromSecret(logger, pgdb, secret, dbv1alpha1.ActionProvision)
}

func (r *PostgresDatabaseReconciler) getAdminURL(ctx context.Context, logger logr.Logger, pgdb *dbv1alpha1.PostgresDatabase, eventAction string) (string, error) {
	secret, err := r.getAdminSecret(ctx, pgdb, eventAction)
	if err != nil {
		return "", err
	}

	return r.adminURLFromSecret(logger, pgdb, secret, eventAction)
}

func (r *PostgresDatabaseReconciler) getAdminSecret(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase, eventAction string) (*corev1.Secret, error) {
	secret := &corev1.Secret{}

	if err := r.Get(ctx, types.NamespacedName{
		Namespace: pgdb.GetNamespace(),
		Name:      pgdb.Spec.External.AdminSecretRef.Name,
	}, secret); err != nil {
		if apierrors.IsNotFound(err) {
			r.Recorder.Eventf(pgdb, nil, corev1.EventTypeWarning,
				dbv1alpha1.EventReasonAdminSecretNotFound, eventAction,
				"Admin secret %q not found", pgdb.Spec.External.AdminSecretRef.Name)

			return nil, fmt.Errorf("%w: %w", errAdminSecretNotFound, err)
		}

		return nil, err
	}

	return secret, nil
}

func (r *PostgresDatabaseReconciler) reconcileAdminSecretFinalizer(
	ctx context.Context, logger logr.Logger, pgdb *dbv1alpha1.PostgresDatabase, secret *corev1.Secret,
) error {
	if !secret.DeletionTimestamp.IsZero() {
		r.Recorder.Eventf(secret, pgdb, corev1.EventTypeWarning,
			dbv1alpha1.EventReasonAdminSecretInUse, dbv1alpha1.ActionProvision,
			"Admin secret %q is being deleted but PostgresDatabase %q still uses it", secret.Name, pgdb.Name)

		return nil
	}

	if !controllerutil.AddFinalizer(secret, adminSecretFinalizerName(pgdb)) {
		return nil
	}

	if err := r.Update(ctx, secret); err != nil {
		return err
	}

	logger.Info("Admin secret finalizer is added", "name", secret.Name)

	return nil
}

func (r *PostgresDatabaseReconciler) cleanupAdminSecretFinalizers(
	ctx context.Context, logger logr.Logger, pgdb *dbv1alpha1.PostgresDatabase, keepSecretName string,
) error {
	secrets := &corev1.SecretList{}

	if err := r.List(ctx, secrets, client.InNamespace(pgdb.Namespace)); err != nil {
		return err
	}

	finalizer := adminSecretFinalizerName(pgdb)

	for i := range secrets.Items {
		secret := &secrets.Items[i]

		if secret.Name == keepSecretName || !controllerutil.RemoveFinalizer(secret, finalizer) {
			continue
		}

		if err := r.Update(ctx, secret); err != nil {
			return err
		}

		logger.Info("Admin secret finalizer is removed", "name", secret.Name)
	}

	return nil
}

func adminSecretFinalizerName(pgdb *dbv1alpha1.PostgresDatabase) string {
	return dbv1alpha1.APIGroup + "/" + string(pgdb.UID)
}

func (r *PostgresDatabaseReconciler) adminURLFromSecret(logger logr.Logger, pgdb *dbv1alpha1.PostgresDatabase, secret *corev1.Secret, eventAction string) (string, error) {
	adminURL, ok := secret.Data[pgdb.Spec.External.AdminSecretRef.Key]
	if !ok {
		r.Recorder.Eventf(pgdb, nil, corev1.EventTypeWarning,
			dbv1alpha1.EventReasonAdminSecretIncorrectKey, eventAction,
			"Incorrect key %q in admin secret %q",
			pgdb.Spec.External.AdminSecretRef.Key, pgdb.Spec.External.AdminSecretRef.Name)

		return "", errSecretKeyNotFound
	}

	logger.Info("Admin URL successfully read",
		"namespace", pgdb.Namespace,
		"name", pgdb.Spec.External.AdminSecretRef.Name,
		"key", pgdb.Spec.External.AdminSecretRef.Key,
	)

	return string(adminURL), nil
}

func (r *PostgresDatabaseReconciler) reconcileDBSecret(ctx context.Context, logger logr.Logger, pgdb *dbv1alpha1.PostgresDatabase, adminURL, secretName string) (DBCredentials, error) {
	secret := &corev1.Secret{}

	err := r.Get(ctx, types.NamespacedName{Name: secretName, Namespace: pgdb.Namespace}, secret)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return r.createConnectionSecret(ctx, logger, pgdb, adminURL, secretName)
		}

		return DBCredentials{}, err
	}

	if err = r.addOwnershipToSecret(ctx, pgdb, secret); err != nil {
		return DBCredentials{}, err
	}

	logger.Info("Secret already exists")

	creds, err := credentialsFromSecret(secret)
	if err != nil {
		r.Recorder.Eventf(pgdb, secret, corev1.EventTypeWarning,
			dbv1alpha1.EventReasonSecretIncorrectKey, dbv1alpha1.ActionProvision,
			"Failed to get secret data: %s", err.Error())

		return DBCredentials{}, err
	}

	same, err := postgres.SameServer(adminURL, creds.connectionURL)
	if err != nil {
		r.Recorder.Eventf(pgdb, secret, corev1.EventTypeWarning,
			dbv1alpha1.EventReasonPostgresInvalidConnectionString, dbv1alpha1.ActionProvision,
			"Invalid connection string")

		return DBCredentials{}, err
	}

	if !same {
		r.Recorder.Eventf(pgdb, secret, corev1.EventTypeWarning,
			dbv1alpha1.EventReasonAdminServerChanged, dbv1alpha1.ActionProvision,
			"Admin secret %q points to another server than connection secret %q",
			pgdb.Spec.External.AdminSecretRef.Name, secret.Name)

		return DBCredentials{}, reconcile.TerminalError(errAdminServerChanged)
	}

	return creds, nil
}

func (r *PostgresDatabaseReconciler) createConnectionSecret(ctx context.Context, logger logr.Logger, pgdb *dbv1alpha1.PostgresDatabase, adminURL, secretName string) (DBCredentials, error) {
	secret, dbCreds, err := r.desiredConnectionSecret(pgdb, secretName, adminURL)
	if err != nil {
		return DBCredentials{}, err
	}

	if err = r.Create(ctx, secret); err != nil {
		return DBCredentials{}, err
	}

	logger.Info("Secret is created")

	r.Recorder.Eventf(pgdb, secret, corev1.EventTypeNormal,
		dbv1alpha1.EventReasonSecretProvisioned, dbv1alpha1.ActionProvision,
		"Secret %q provisioned", secret.Name)

	return dbCreds, nil
}

func (r *PostgresDatabaseReconciler) desiredConnectionSecret(pgdb *dbv1alpha1.PostgresDatabase, secretName, adminURL string) (*corev1.Secret, DBCredentials, error) {
	u, err := url.Parse(adminURL)
	if err != nil {
		r.Recorder.Eventf(pgdb, nil, corev1.EventTypeWarning,
			dbv1alpha1.EventReasonPostgresInvalidConnectionString, dbv1alpha1.ActionProvision,
			"Invalid admin connection string")

		return nil, DBCredentials{}, errInvalidAdminURL
	}

	username := pgdb.Spec.Database
	pwd := rand.Text()
	u.User = url.UserPassword(username, pwd)
	u.Path = "/" + pgdb.Spec.Database
	connectionURL := u.String()

	secret := &corev1.Secret{
		ObjectMeta: ctrl.ObjectMeta{
			Name:      secretName,
			Namespace: pgdb.Namespace,
			Labels:    map[string]string{dbv1alpha1.WatchedLabel: dbv1alpha1.WatchedValue},
		},
		StringData: map[string]string{
			connectionSecretKeyURL:      connectionURL,
			connectionSecretKeyUsername: username,
			connectionSecretKeyPassword: pwd,
		},
	}

	if err = controllerutil.SetControllerReference(pgdb, secret, r.Scheme); err != nil {
		return nil, DBCredentials{}, err
	}

	return secret, DBCredentials{password: pwd, connectionURL: connectionURL}, nil
}

func (r *PostgresDatabaseReconciler) addOwnershipToSecret(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase, secret *corev1.Secret) error {
	if controllerutil.HasControllerReference(secret) {
		return nil
	}

	if err := controllerutil.SetControllerReference(pgdb, secret, r.Scheme); err != nil {
		return err
	}

	return r.Update(ctx, secret)
}

func credentialsFromSecret(secret *corev1.Secret) (DBCredentials, error) {
	connectionURL, ok := secret.Data[connectionSecretKeyURL]
	if !ok {
		return DBCredentials{}, fmt.Errorf("%w: %q", errIncorrectSecretKey, connectionSecretKeyURL)
	}

	pwd, ok := secret.Data[connectionSecretKeyPassword]
	if !ok {
		return DBCredentials{}, fmt.Errorf("%w: %q", errIncorrectSecretKey, connectionSecretKeyPassword)
	}

	return DBCredentials{password: string(pwd), connectionURL: string(connectionURL)}, nil
}
