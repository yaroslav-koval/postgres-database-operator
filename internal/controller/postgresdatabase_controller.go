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

package controller

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/url"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
	"github.com/yaroslav-koval/postgres-database-operator/internal/postgres"
)

// PostgresDatabaseReconciler reconciles a PostgresDatabase object
type PostgresDatabaseReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// +kubebuilder:rbac:groups=db.yaroslav-koval.github.io,resources=postgresdatabases,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=db.yaroslav-koval.github.io,resources=postgresdatabases/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=db.yaroslav-koval.github.io,resources=postgresdatabases/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch;create;update

const (
	finalizerName          = "db.yaroslav-koval.github.io/finalizer"
	connectionSecretSuffix = "-connection"

	connectionSecretKeyURL      = "url"
	connectionSecretKeyUsername = "username"
	connectionSecretKeyPassword = "password"
)

var (
	errAdminSecretNotFound = errors.New("admin secret not found")
	errSecretKeyNotExist   = errors.New("secret key not exists")
	errInvalidAdminURL     = errors.New("admin URL is not a valid URL")
	errIncorrectSecretKey  = errors.New("incorrect secret key")
)

var conditionReasons = []struct {
	err             error
	conditionReason string
}{
	{errAdminSecretNotFound, dbv1alpha1.ReasonAdminSecretNotFound},
	{errSecretKeyNotExist, dbv1alpha1.ReasonIncorrectResource},
	{errInvalidAdminURL, dbv1alpha1.ReasonIncorrectResource},
	{errIncorrectSecretKey, dbv1alpha1.ReasonIncorrectResource},
	{postgres.ErrConnect, dbv1alpha1.ReasonPostgresConnection},
	{postgres.ErrNotOwned, dbv1alpha1.ReasonIncorrectResource},
	{postgres.ErrPasswordMismatch, dbv1alpha1.ReasonIncorrectResource},
}

type DBCredentials struct {
	password      string
	connectionURL string
}

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// TODO(user): Modify the Reconcile function to compare the state specified by
// the PostgresDatabase object against the actual cluster state, and then
// perform operations to make the cluster state reflect the state specified by
// the user.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.25.0/pkg/reconcile
func (r *PostgresDatabaseReconciler) Reconcile(ctx context.Context, req ctrl.Request) (res ctrl.Result, err error) {
	logger := logf.FromContext(ctx)

	logger.Info("Reconciliation started", "name", req.NamespacedName)
	defer logger.Info("Reconciliation finished", "name", req.NamespacedName)

	pgdb := &dbv1alpha1.PostgresDatabase{}
	if err := r.Get(ctx, req.NamespacedName, pgdb); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	secretName := pgdb.Name + connectionSecretSuffix

	if !pgdb.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.cleanupAndRemoveFinalizer(ctx, logger, pgdb, secretName)
	}

	if err := r.reconcileFinalizer(ctx, logger, pgdb); err != nil {
		return ctrl.Result{}, err
	}

	if err := r.reconcileInitialStatus(ctx, pgdb); err != nil {
		return ctrl.Result{}, err
	}

	// write error or success status.
	// Happens after removing finalizer, otherwise it sets condition True after finalizer is removed.
	// Also, adding first condition failure shouldn't trigger another status write.
	defer func() {
		if deferErr := r.reconcileStatus(ctx, logger, pgdb, secretName, err); deferErr != nil {
			err = deferErr
		}
	}()

	adminURL, err := r.getAdminURL(ctx, pgdb)
	if err != nil {
		return ctrl.Result{}, err
	}

	logger.Info("Admin URL successfully read",
		"namespace", pgdb.Namespace,
		"name", pgdb.Spec.External.AdminSecretRef.Name,
		"key", pgdb.Spec.External.AdminSecretRef.Key,
	)

	dbCreds, err := r.reconcileDBSecret(ctx, logger, pgdb, adminURL, secretName)
	if err != nil {
		return ctrl.Result{}, err
	}

	changed, err := r.reconcileDatabase(ctx, pgdb, adminURL, dbCreds)
	if err != nil {
		return ctrl.Result{}, err
	}

	logger.Info("Role and database are ready", "database", pgdb.Spec.Database, "changed", changed)

	return ctrl.Result{}, nil
}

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

func (r *PostgresDatabaseReconciler) reconcileInitialStatus(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase) error {
	if len(pgdb.Status.Conditions) != 0 {
		return nil
	}

	meta.SetStatusCondition(&pgdb.Status.Conditions, metav1.Condition{
		Type:               dbv1alpha1.ConditionReady,
		Status:             metav1.ConditionUnknown,
		ObservedGeneration: pgdb.Generation,
		Reason:             dbv1alpha1.ReasonReconciling,
		Message:            "Starting reconciliation",
	})

	return r.Status().Update(ctx, pgdb)
}

func (r *PostgresDatabaseReconciler) reconcileStatus(
	ctx context.Context, logger logr.Logger, pgdb *dbv1alpha1.PostgresDatabase, secretName string, reconcileErr error,
) error {
	pgdb.Status.SecretName = secretName

	if reconcileErr != nil {
		isUpdated := meta.SetStatusCondition(&pgdb.Status.Conditions, metav1.Condition{
			Type:               dbv1alpha1.ConditionReady,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: pgdb.Generation,
			Reason:             conditionReason(reconcileErr),
			Message:            reconcileErr.Error(),
		})
		if !isUpdated {
			return nil
		}

		if err := r.Status().Update(ctx, pgdb); err != nil {
			logger.Error(err, "Failed to update failure status", "originalErr", reconcileErr)
		}

		return nil
	}

	isUpdated := meta.SetStatusCondition(&pgdb.Status.Conditions, metav1.Condition{
		Type:               dbv1alpha1.ConditionReady,
		Status:             metav1.ConditionTrue,
		ObservedGeneration: pgdb.Generation,
		Reason:             dbv1alpha1.ReasonProvisioned,
		Message:            "Database and role are ready",
	})
	if !isUpdated {
		return nil
	}

	// reconcile is success, but status update failed - return error for Reconcile.
	if err := r.Status().Update(ctx, pgdb); err != nil {
		logger.Error(err, "Failed to update success status")

		return err
	}

	return nil
}

func conditionReason(err error) string {
	for _, cr := range conditionReasons {
		if errors.Is(err, cr.err) {
			return cr.conditionReason
		}
	}

	return dbv1alpha1.ReasonReconcileFailed
}

func (r *PostgresDatabaseReconciler) getAdminURL(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase) (string, error) {
	secret := &corev1.Secret{}

	if err := r.Get(ctx, types.NamespacedName{
		Namespace: pgdb.GetNamespace(),
		Name:      pgdb.Spec.External.AdminSecretRef.Name,
	}, secret); err != nil {
		if apierrors.IsNotFound(err) {
			return "", fmt.Errorf("%w: %w", errAdminSecretNotFound, err)
		}

		return "", err
	}

	adminURL, ok := secret.Data[pgdb.Spec.External.AdminSecretRef.Key]
	if !ok {
		return "", errSecretKeyNotExist
	}

	return string(adminURL), nil
}

func (r *PostgresDatabaseReconciler) reconcileDBSecret(ctx context.Context, logger logr.Logger, pgdb *dbv1alpha1.PostgresDatabase, adminURL, secretName string) (DBCredentials, error) {
	secret := &corev1.Secret{}
	if err := r.Get(ctx, types.NamespacedName{Name: secretName, Namespace: pgdb.Namespace}, secret); err != nil {
		if apierrors.IsNotFound(err) {
			secret, dbCreds, err := r.desiredConnectionSecret(pgdb, secretName, adminURL)
			if err != nil {
				return DBCredentials{}, err
			}

			if err = r.Create(ctx, secret); err != nil {
				return DBCredentials{}, err
			}

			logger.Info("Secret is created")

			return dbCreds, nil
		}

		return DBCredentials{}, err
	}

	if err := r.addOwnershipToSecret(ctx, pgdb, secret); err != nil {
		return DBCredentials{}, err
	}

	logger.Info("Secret already exists")

	connectionURL, ok := secret.Data[connectionSecretKeyURL]
	if !ok {
		return DBCredentials{}, fmt.Errorf("%w: %q", errIncorrectSecretKey, connectionSecretKeyURL)
	}

	pwd, ok := secret.Data[connectionSecretKeyPassword]
	if !ok {
		return DBCredentials{}, fmt.Errorf("%w: %q", errIncorrectSecretKey, connectionSecretKeyPassword)
	}

	dbCreds := DBCredentials{
		password:      string(pwd),
		connectionURL: string(connectionURL),
	}

	return dbCreds, nil
}

func (r *PostgresDatabaseReconciler) desiredConnectionSecret(pgdb *dbv1alpha1.PostgresDatabase, secretName, adminURL string) (*corev1.Secret, DBCredentials, error) {
	u, err := url.Parse(adminURL)
	if err != nil {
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

func (r *PostgresDatabaseReconciler) reconcileDatabase(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase, adminURL string, creds DBCredentials) (bool, error) {
	owner := constructOwnerFromPGDB(pgdb)

	changed, err := postgres.ReconcileRoleAndDatabase(
		ctx, adminURL, creds.connectionURL, pgdb.Spec.Database, creds.password, pgdb.Spec.Database, owner,
	)
	if errors.Is(err, postgres.ErrPasswordMismatch) || errors.Is(err, postgres.ErrNotOwned) {
		return changed, reconcile.TerminalError(err)
	}

	return changed, err
}

func (r *PostgresDatabaseReconciler) cleanupResources(ctx context.Context, logger logr.Logger, pgdb *dbv1alpha1.PostgresDatabase, secretName string) error {
	if pgdb.Spec.DeletionPolicy == dbv1alpha1.DeletionPolicyRetain {
		return r.cleanupWithRetention(ctx, logger, pgdb, secretName)
	}

	return r.cleanupWithDeletion(ctx, logger, pgdb)
}

func (r *PostgresDatabaseReconciler) cleanupWithRetention(ctx context.Context, logger logr.Logger, pgdb *dbv1alpha1.PostgresDatabase, secretName string) error {
	logger.Info("DB and role retained",
		"deletionPolicy", pgdb.Spec.DeletionPolicy,
		"database", pgdb.Spec.Database)

	secret := &corev1.Secret{}
	err := r.Get(ctx, types.NamespacedName{
		Namespace: pgdb.Namespace,
		Name:      secretName,
	}, secret)
	if err != nil {
		return client.IgnoreNotFound(err)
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

	return nil
}

func (r *PostgresDatabaseReconciler) cleanupWithDeletion(ctx context.Context, logger logr.Logger, pgdb *dbv1alpha1.PostgresDatabase) error {
	adminURL, err := r.getAdminURL(ctx, pgdb)
	if err != nil {
		return err
	}

	owner := constructOwnerFromPGDB(pgdb)

	isDeleted, err := postgres.CleanupRoleAndDatabase(ctx, adminURL, pgdb.Spec.Database, pgdb.Spec.Database, owner)
	if err != nil {
		if errors.Is(err, postgres.ErrNotOwned) {
			// not owned object shouldn't block resource deletion.
			logger.Info("DB drop skipped",
				"reason", err.Error())
			return nil
		}

		return err
	}

	logger.Info("DB cleanup finished",
		"database", pgdb.Spec.Database,
		"isDBDeleted", isDeleted)

	return nil
}

func constructOwnerFromPGDB(pgdb *dbv1alpha1.PostgresDatabase) string {
	return pgdb.Namespace + "/" + pgdb.Name
}

// SetupWithManager sets up the controller with the Manager.
func (r *PostgresDatabaseReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&dbv1alpha1.PostgresDatabase{}).
		Named("postgresdatabase").
		Complete(r)
}
