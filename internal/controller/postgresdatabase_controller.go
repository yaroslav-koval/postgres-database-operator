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
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"net/url"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
	"github.com/yaroslav-koval/postgres-database-operator/internal/postgres"
)

// PostgresDatabaseReconciler reconciles a PostgresDatabase object
type PostgresDatabaseReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder events.EventRecorder
}

// +kubebuilder:rbac:groups=db.yaroslav-koval.github.io,resources=postgresdatabases,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=db.yaroslav-koval.github.io,resources=postgresdatabases/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=db.yaroslav-koval.github.io,resources=postgresdatabases/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;list;watch;create;update
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

const (
	finalizerName          = dbv1alpha1.APIGroup + "/finalizer"
	connectionSecretSuffix = "-connection"

	connectionSecretKeyURL      = "url"
	connectionSecretKeyUsername = "username"
	connectionSecretKeyPassword = "password"
)

var (
	errAdminSecretNotFound      = errors.New("admin secret not found")
	errSecretKeyNotFound        = errors.New("secret key not found")
	errInvalidAdminURL          = errors.New("admin URL is not a valid URL")
	errIncorrectSecretKey       = errors.New("incorrect secret key")
	errUnexpectedDeletionPolicy = errors.New("unexpected DeletionPolicy")
	errAdminServerChanged       = errors.New("admin secret points to another server than the connection secret")
)

var conditionReasons = []struct {
	err             error
	conditionReason string
}{
	{errAdminSecretNotFound, dbv1alpha1.ReasonAdminSecretNotFound},
	{errSecretKeyNotFound, dbv1alpha1.ReasonIncorrectResource},
	{errInvalidAdminURL, dbv1alpha1.ReasonIncorrectResource},
	{errIncorrectSecretKey, dbv1alpha1.ReasonIncorrectResource},
	{errAdminServerChanged, dbv1alpha1.ReasonIncorrectResource},
	{postgres.ErrInvalidURL, dbv1alpha1.ReasonIncorrectResource},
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

	adminURL, err := r.getAdminURL(ctx, logger, pgdb, dbv1alpha1.ActionProvision)
	if err != nil {
		return ctrl.Result{}, err
	}

	dbCreds, err := r.reconcileDBSecret(ctx, logger, pgdb, adminURL, secretName)
	if err != nil {
		return ctrl.Result{}, err
	}

	if err = r.reconcileRoleAndDatabase(ctx, logger, pgdb, adminURL, dbCreds); err != nil {
		return ctrl.Result{}, err
	}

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

func (r *PostgresDatabaseReconciler) getAdminURL(ctx context.Context, logger logr.Logger, pgdb *dbv1alpha1.PostgresDatabase, eventAction string) (string, error) {
	secret := &corev1.Secret{}

	if err := r.Get(ctx, types.NamespacedName{
		Namespace: pgdb.GetNamespace(),
		Name:      pgdb.Spec.External.AdminSecretRef.Name,
	}, secret); err != nil {
		if apierrors.IsNotFound(err) {
			r.Recorder.Eventf(pgdb, nil, corev1.EventTypeWarning,
				dbv1alpha1.EventReasonAdminSecretNotFound, eventAction,
				"Admin secret %q not found", pgdb.Spec.External.AdminSecretRef.Name)

			return "", fmt.Errorf("%w: %w", errAdminSecretNotFound, err)
		}

		return "", err
	}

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

func (r *PostgresDatabaseReconciler) postgresConnect(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase, adminURL, eventAction string) (*postgres.Client, error) {
	pg, err := postgres.Connect(ctx, adminURL)
	if err != nil {
		switch {
		case errors.Is(err, postgres.ErrInvalidURL):
			r.Recorder.Eventf(pgdb, nil, corev1.EventTypeWarning,
				dbv1alpha1.EventReasonPostgresInvalidConnectionString, eventAction,
				"Invalid admin connection string")
		default:
			r.Recorder.Eventf(pgdb, nil, corev1.EventTypeWarning,
				dbv1alpha1.EventReasonPostgresConnectionFailed, eventAction,
				"Postgres connection failed: %s", err.Error())
		}

		return nil, err
	}

	return pg, nil
}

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

func constructOwnerFromPGDB(pgdb *dbv1alpha1.PostgresDatabase) string {
	return pgdb.Namespace + "/" + pgdb.Name
}

const indexSecretName = ".spec.external.adminSecretRef.name"

// SetupWithManager sets up the controller with the Manager.
func (r *PostgresDatabaseReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &dbv1alpha1.PostgresDatabase{}, indexSecretName,
		func(object client.Object) []string {
			pgdb, ok := object.(*dbv1alpha1.PostgresDatabase)
			if !ok {
				return nil
			}

			if pgdb == nil || pgdb.Spec.External.AdminSecretRef.Name == "" {
				return nil
			}

			return []string{pgdb.Spec.External.AdminSecretRef.Name}
		},
	); err != nil {
		return err
	}

	watchesMappingFunc := func(ctx context.Context, object client.Object) []reconcile.Request {
		var ls dbv1alpha1.PostgresDatabaseList

		if err := r.List(ctx, &ls,
			client.InNamespace(object.GetNamespace()), client.MatchingFields{indexSecretName: object.GetName()}); err != nil {
			logf.FromContext(ctx).Error(err, "Failed to list PostgresDatabases")

			return nil
		}

		rrs := make([]reconcile.Request, 0, len(ls.Items))

		for _, item := range ls.Items {
			rrs = append(rrs, reconcile.Request{
				NamespacedName: types.NamespacedName{Name: item.Name, Namespace: item.Namespace},
			})
		}

		return rrs
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&dbv1alpha1.PostgresDatabase{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Owns(&corev1.Secret{}).
		Watches(
			&corev1.Secret{},
			// admin secret operations trigger pgdb.Reconcile()
			handler.EnqueueRequestsFromMapFunc(watchesMappingFunc),
			// to watch only "data" updates
			builder.WithPredicates(secretDataChangedPredicate()),
		).
		Named("postgresdatabase").
		Complete(r)
}

func secretDataChangedPredicate() predicate.Funcs {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			objectOld, ok := e.ObjectOld.(*corev1.Secret)
			if !ok {
				return false
			}

			objectNew, ok := e.ObjectNew.(*corev1.Secret)
			if !ok {
				return false
			}

			return !maps.EqualFunc(objectOld.Data, objectNew.Data, bytes.Equal)
		},
	}
}

func CacheOptions() cache.Options {
	return cache.Options{
		ByObject: map[client.Object]cache.ByObject{
			&corev1.Secret{}: {
				Label: labels.SelectorFromSet(labels.Set{dbv1alpha1.WatchedLabel: dbv1alpha1.WatchedValue}),
			},
		},
	}
}
