package controller

import (
	"errors"
	"fmt"

	"github.com/onsi/ginkgo/v2"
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

const (
	testDatabase     = "app_db"
	testSecretName   = "app-connection"
	testAdminURL     = "postgres://admin:adminpwd@db.local:5432/postgres"
	invalidAdminURL  = "postgres://admin:adminpwd@db.local:notaport/postgres"
	eventsBufferSize = 10
)

var _ = ginkgo.Describe("conditionReason", func() {
	secretNotFound := apierrors.NewNotFound(schema.GroupResource{Resource: "secrets"}, "postgres-admin")

	ginkgo.DescribeTable("maps an error to a condition reason",
		func(err error, want string) {
			got := conditionReason(err)

			gomega.Expect(got).To(gomega.Equal(want))
		},
		ginkgo.Entry("admin secret not found", errAdminSecretNotFound, dbv1alpha1.ReasonAdminSecretNotFound),
		ginkgo.Entry("secret key not found", errSecretKeyNotFound, dbv1alpha1.ReasonIncorrectResource),
		ginkgo.Entry("invalid admin URL", errInvalidAdminURL, dbv1alpha1.ReasonIncorrectResource),
		ginkgo.Entry("incorrect secret key", errIncorrectSecretKey, dbv1alpha1.ReasonIncorrectResource),
		ginkgo.Entry("admin server changed", errAdminServerChanged, dbv1alpha1.ReasonIncorrectResource),
		ginkgo.Entry("postgres invalid URL", postgres.ErrInvalidURL, dbv1alpha1.ReasonIncorrectResource),
		ginkgo.Entry("postgres connect", postgres.ErrConnect, dbv1alpha1.ReasonPostgresConnection),
		ginkgo.Entry("postgres not owned", postgres.ErrNotOwned, dbv1alpha1.ReasonIncorrectResource),
		ginkgo.Entry("postgres password mismatch", postgres.ErrPasswordMismatch, dbv1alpha1.ReasonIncorrectResource),
		ginkgo.Entry(
			"wrapped mapped error",
			fmt.Errorf("reconcile role: %w", postgres.ErrConnect),
			dbv1alpha1.ReasonPostgresConnection,
		),
		ginkgo.Entry(
			"terminal error",
			reconcile.TerminalError(postgres.ErrNotOwned),
			dbv1alpha1.ReasonIncorrectResource,
		),
		ginkgo.Entry(
			"admin secret not found with the API error",
			fmt.Errorf("%w: %w", errAdminSecretNotFound, secretNotFound),
			dbv1alpha1.ReasonAdminSecretNotFound,
		),
		ginkgo.Entry("unknown error", errors.New("update failed"), dbv1alpha1.ReasonReconcileFailed),
	)
})

var _ = ginkgo.Describe("credentialsFromSecret", func() {
	ginkgo.DescribeTable("reads the credentials of a Secret",
		func(data map[string][]byte, want DBCredentials, missingKey string) {
			got, err := credentialsFromSecret(&corev1.Secret{Data: data})

			if missingKey != "" {
				gomega.Expect(err).To(gomega.MatchError(errIncorrectSecretKey))
				gomega.Expect(err).To(gomega.MatchError(gomega.ContainSubstring(missingKey)))

				return
			}

			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			gomega.Expect(got).To(gomega.Equal(want))
		},
		ginkgo.Entry(
			"both keys",
			map[string][]byte{
				connectionSecretKeyURL:      []byte("postgres://app:pwd@db.local:5432/app"),
				connectionSecretKeyPassword: []byte("pwd"),
			},
			DBCredentials{password: "pwd", connectionURL: "postgres://app:pwd@db.local:5432/app"},
			"",
		),
		ginkgo.Entry(
			"no url key",
			map[string][]byte{connectionSecretKeyPassword: []byte("pwd")},
			DBCredentials{},
			connectionSecretKeyURL,
		),
		ginkgo.Entry(
			"no password key",
			map[string][]byte{connectionSecretKeyURL: []byte("postgres://app:pwd@db.local:5432/app")},
			DBCredentials{},
			connectionSecretKeyPassword,
		),
		ginkgo.Entry("no data", nil, DBCredentials{}, connectionSecretKeyURL),
	)
})

var _ = ginkgo.Describe("desiredConnectionSecret", func() {
	ginkgo.It("generates a new password on every call", func() {
		r, _ := newTestReconciler()
		pgdb := newTestPGDB()

		_, first, err := r.desiredConnectionSecret(pgdb, testSecretName, testAdminURL)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		_, second, err := r.desiredConnectionSecret(pgdb, testSecretName, testAdminURL)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		gomega.Expect(second.password).NotTo(gomega.Equal(first.password))
	})

	ginkgo.It("rejects an invalid admin URL and records a warning without secrets", func() {
		r, recorder := newTestReconciler()

		secret, _, err := r.desiredConnectionSecret(newTestPGDB(), testSecretName, invalidAdminURL)

		gomega.Expect(err).To(gomega.MatchError(errInvalidAdminURL))
		gomega.Expect(secret).To(gomega.BeNil(), "no Secret is built for an invalid admin URL")
		gomega.Expect(recorder.Events).To(gomega.HaveLen(1))

		recorded := <-recorder.Events

		gomega.Expect(recorded).To(gomega.HavePrefix(
			corev1.EventTypeWarning + " " + dbv1alpha1.EventReasonPostgresInvalidConnectionString))
		gomega.Expect(recorded).NotTo(gomega.ContainSubstring("db.local"))
		gomega.Expect(recorded).NotTo(gomega.ContainSubstring("adminpwd"))
	})
})

func newTestReconciler() (*PostgresDatabaseReconciler, *events.FakeRecorder) {
	scheme := runtime.NewScheme()

	err := dbv1alpha1.AddToScheme(scheme)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	recorder := events.NewFakeRecorder(eventsBufferSize)

	return &PostgresDatabaseReconciler{Scheme: scheme, Recorder: recorder}, recorder
}

func newTestPGDB() *dbv1alpha1.PostgresDatabase {
	return &dbv1alpha1.PostgresDatabase{
		Name:      "app",
		Namespace: "team-a",
		UID:       "pgdb-uid",
		Spec:      dbv1alpha1.PostgresDatabaseSpec{Database: testDatabase},
	}
}

var _ = ginkgo.Describe("secretChangedPredicate", func() {
	data := map[string][]byte{"url": []byte("postgres://db.local/postgres")}
	deletionTimestamp := metav1.Now()

	ginkgo.DescribeTable("filters Update events",
		func(objectOld, objectNew client.Object, want bool) {
			got := secretChangedPredicate().Update(event.UpdateEvent{ObjectOld: objectOld, ObjectNew: objectNew})

			gomega.Expect(got).To(gomega.Equal(want))
		},
		ginkgo.Entry(
			"same data and a new annotation",
			&corev1.Secret{Data: data},
			&corev1.Secret{
				Annotations: map[string]string{"test": "1"},
				Data:        data,
			},
			false,
		),
		ginkgo.Entry(
			"deletion timestamp appears and the data is the same",
			&corev1.Secret{Data: data},
			&corev1.Secret{
				DeletionTimestamp: &deletionTimestamp,
				Data:              data,
			},
			true,
		),
		ginkgo.Entry(
			"deletion timestamp already set and the data is the same",
			&corev1.Secret{
				DeletionTimestamp: &deletionTimestamp,
				Data:              data,
			},
			&corev1.Secret{
				DeletionTimestamp: &deletionTimestamp,
				Data:              data,
			},
			false,
		),
		ginkgo.Entry(
			"value changed",
			&corev1.Secret{Data: data},
			&corev1.Secret{Data: map[string][]byte{"url": []byte("postgres://other.local/postgres")}},
			true,
		),
		ginkgo.Entry(
			"key added",
			&corev1.Secret{Data: data},
			&corev1.Secret{Data: map[string][]byte{"url": data["url"], "note": []byte("x")}},
			true,
		),
		ginkgo.Entry("key removed", &corev1.Secret{Data: data}, &corev1.Secret{}, true),
		ginkgo.Entry("both without data", &corev1.Secret{}, &corev1.Secret{}, false),
	)

	ginkgo.It("passes Create, Delete and Generic events", func() {
		secret := &corev1.Secret{}

		p := secretChangedPredicate()

		gotCreate := p.Create(event.CreateEvent{Object: secret})
		gotDelete := p.Delete(event.DeleteEvent{Object: secret})
		gotGeneric := p.Generic(event.GenericEvent{Object: secret})

		gomega.Expect(gotCreate).To(gomega.BeTrue(), "Create events pass")
		gomega.Expect(gotDelete).To(gomega.BeTrue(), "Delete events pass")
		gomega.Expect(gotGeneric).To(gomega.BeTrue(), "Generic events pass")
	})
})
