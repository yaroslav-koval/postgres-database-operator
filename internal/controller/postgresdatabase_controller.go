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
	"errors"
	"maps"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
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
// +kubebuilder:rbac:groups="",resources=secrets,verbs=list;watch;create;update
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

	adminURL, err := r.reconcileAdminURL(ctx, logger, pgdb)
	if err != nil {
		return ctrl.Result{}, err
	}

	pg, err := r.postgresConnect(ctx, pgdb, adminURL, dbv1alpha1.ActionProvision)
	if err != nil {
		return ctrl.Result{}, err
	}
	defer pg.Close()

	dbCreds, err := r.reconcileDBSecret(ctx, logger, pgdb, adminURL, secretName)
	if err != nil {
		return ctrl.Result{}, err
	}

	if err = r.reconcileRoleAndDatabase(ctx, logger, pgdb, pg, dbCreds); err != nil {
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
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
			// to watch only "data" updates and the deletion timestamp appearing
			builder.WithPredicates(secretChangedPredicate()),
		).
		Named("postgresdatabase").
		Complete(r)
}

func secretChangedPredicate() predicate.Funcs {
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

			deletionStarted := objectOld.DeletionTimestamp.IsZero() && !objectNew.DeletionTimestamp.IsZero()

			return deletionStarted || !maps.EqualFunc(objectOld.Data, objectNew.Data, bytes.Equal)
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
