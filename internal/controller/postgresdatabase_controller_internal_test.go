package controller

import (
	"errors"
	"fmt"
	"testing"

	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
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

func TestCredentialsFromSecret(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		data       map[string][]byte
		want       DBCredentials
		missingKey string
	}{
		{
			name: "both keys",
			data: map[string][]byte{
				connectionSecretKeyURL:      []byte("postgres://app:pwd@db.local:5432/app"),
				connectionSecretKeyPassword: []byte("pwd"),
			},
			want: DBCredentials{password: "pwd", connectionURL: "postgres://app:pwd@db.local:5432/app"},
		},
		{
			name:       "no url key",
			data:       map[string][]byte{connectionSecretKeyPassword: []byte("pwd")},
			missingKey: connectionSecretKeyURL,
		},
		{
			name:       "no password key",
			data:       map[string][]byte{connectionSecretKeyURL: []byte("postgres://app:pwd@db.local:5432/app")},
			missingKey: connectionSecretKeyPassword,
		},
		{
			name:       "no data",
			missingKey: connectionSecretKeyURL,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			g := gomega.NewWithT(t)

			got, err := credentialsFromSecret(&corev1.Secret{Data: tc.data})

			if tc.missingKey != "" {
				g.Expect(err).To(gomega.MatchError(errIncorrectSecretKey))
				g.Expect(err).To(gomega.MatchError(gomega.ContainSubstring(tc.missingKey)))

				return
			}

			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(got).To(gomega.Equal(tc.want))
		})
	}
}

const (
	testDatabase     = "app_db"
	testSecretName   = "app-connection"
	testAdminURL     = "postgres://admin:adminpwd@db.local:5432/postgres"
	invalidAdminURL  = "postgres://admin:adminpwd@db.local:notaport/postgres"
	eventsBufferSize = 10
)

func TestDesiredConnectionSecretGeneratesNewPassword(t *testing.T) {
	t.Parallel()

	g := gomega.NewWithT(t)
	r, _ := newTestReconciler(t)
	pgdb := newTestPGDB()

	_, first, err := r.desiredConnectionSecret(pgdb, testSecretName, testAdminURL)
	g.Expect(err).NotTo(gomega.HaveOccurred())

	_, second, err := r.desiredConnectionSecret(pgdb, testSecretName, testAdminURL)
	g.Expect(err).NotTo(gomega.HaveOccurred())

	g.Expect(second.password).NotTo(gomega.Equal(first.password))
}

func newTestReconciler(t *testing.T) (*PostgresDatabaseReconciler, *events.FakeRecorder) {
	t.Helper()

	scheme := runtime.NewScheme()

	err := dbv1alpha1.AddToScheme(scheme)
	gomega.NewWithT(t).Expect(err).NotTo(gomega.HaveOccurred())

	recorder := events.NewFakeRecorder(eventsBufferSize)

	return &PostgresDatabaseReconciler{Scheme: scheme, Recorder: recorder}, recorder
}

func newTestPGDB() *dbv1alpha1.PostgresDatabase {
	return &dbv1alpha1.PostgresDatabase{
		ObjectMeta: metav1.ObjectMeta{Name: "app", Namespace: "team-a", UID: "pgdb-uid"},
		Spec:       dbv1alpha1.PostgresDatabaseSpec{Database: testDatabase},
	}
}

func TestDesiredConnectionSecretInvalidAdminURL(t *testing.T) {
	t.Parallel()

	g := gomega.NewWithT(t)
	r, recorder := newTestReconciler(t)

	secret, _, err := r.desiredConnectionSecret(newTestPGDB(), testSecretName, invalidAdminURL)

	g.Expect(err).To(gomega.MatchError(errInvalidAdminURL))
	g.Expect(secret).To(gomega.BeNil())
	g.Expect(recorder.Events).To(gomega.HaveLen(1))

	recorded := <-recorder.Events

	g.Expect(recorded).To(gomega.HavePrefix(
		corev1.EventTypeWarning + " " + dbv1alpha1.EventReasonPostgresInvalidConnectionString))
	g.Expect(recorded).NotTo(gomega.ContainSubstring("db.local"))
	g.Expect(recorded).NotTo(gomega.ContainSubstring("adminpwd"))
}

func TestSecretChangedPredicateUpdate(t *testing.T) {
	t.Parallel()

	data := map[string][]byte{"url": []byte("postgres://db.local/postgres")}
	deletionTimestamp := metav1.Now()

	cases := []struct {
		name      string
		objectOld client.Object
		objectNew client.Object
		want      bool
	}{
		{
			name:      "same data and a new annotation",
			objectOld: &corev1.Secret{Data: data},
			objectNew: &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{"test": "1"}},
				Data:       data,
			},
			want: false,
		},
		{
			name:      "deletion timestamp appears and the data is the same",
			objectOld: &corev1.Secret{Data: data},
			objectNew: &corev1.Secret{
				DeletionTimestamp: &deletionTimestamp,
				Data:              data,
			},
			want: true,
		},
		{
			name: "deletion timestamp already set and the data is the same",
			objectOld: &corev1.Secret{
				DeletionTimestamp: &deletionTimestamp,
				Data:              data,
			},
			objectNew: &corev1.Secret{
				DeletionTimestamp: &deletionTimestamp,
				Data:              data,
			},
			want: false,
		},
		{
			name:      "value changed",
			objectOld: &corev1.Secret{Data: data},
			objectNew: &corev1.Secret{Data: map[string][]byte{"url": []byte("postgres://other.local/postgres")}},
			want:      true,
		},
		{
			name:      "key added",
			objectOld: &corev1.Secret{Data: data},
			objectNew: &corev1.Secret{Data: map[string][]byte{"url": data["url"], "note": []byte("x")}},
			want:      true,
		},
		{
			name:      "key removed",
			objectOld: &corev1.Secret{Data: data},
			objectNew: &corev1.Secret{},
			want:      true,
		},
		{
			name:      "both without data",
			objectOld: &corev1.Secret{},
			objectNew: &corev1.Secret{},
			want:      false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			g := gomega.NewWithT(t)

			got := secretChangedPredicate().Update(event.UpdateEvent{ObjectOld: tc.objectOld, ObjectNew: tc.objectNew})

			g.Expect(got).To(gomega.Equal(tc.want))
		})
	}
}

func TestSecretChangedPredicateOtherEvents(t *testing.T) {
	t.Parallel()

	g := gomega.NewWithT(t)
	secret := &corev1.Secret{}

	p := secretChangedPredicate()

	gotCreate := p.Create(event.CreateEvent{Object: secret})
	gotDelete := p.Delete(event.DeleteEvent{Object: secret})
	gotGeneric := p.Generic(event.GenericEvent{Object: secret})

	g.Expect(gotCreate).To(gomega.BeTrue())
	g.Expect(gotDelete).To(gomega.BeTrue())
	g.Expect(gotGeneric).To(gomega.BeTrue())
}
