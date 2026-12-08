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

package controller_test

import (
	"context"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	dbv1alpha1 "github.com/yaroslav-koval/postgres-database-operator/api/v1alpha1"
)

var _ = ginkgo.Describe("PostgresDatabase controller", func() {
	var namespace string

	ginkgo.BeforeEach(func(ctx ginkgo.SpecContext) {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "test-"}}

		err := k8sClient.Create(ctx, ns)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		namespace = ns.Name
	})

	ginkgo.It("reports a missing admin Secret and creates nothing", func(ctx ginkgo.SpecContext) {
		pgdb := newPostgresDatabase(namespace, "missing-admin", "no-such-secret")

		err := k8sClient.Create(ctx, pgdb)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		gomega.Eventually(ctx, func(g gomega.Gomega) {
			got := getPostgresDatabase(ctx, g, pgdb)

			g.Expect(controllerutil.ContainsFinalizer(got, dbv1alpha1.APIGroup+"/finalizer")).To(gomega.BeTrue())
		}).Should(gomega.Succeed())

		expectNotReady(ctx, pgdb, dbv1alpha1.ReasonAdminSecretNotFound)
		expectEvent(ctx, pgdb, corev1.EventTypeWarning, dbv1alpha1.EventReasonAdminSecretNotFound)
		expectNoConnectionSecret(ctx, pgdb)
	})

	ginkgo.It("reports an incorrect admin Secret key and creates nothing", func(ctx ginkgo.SpecContext) {
		adminSecret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "admin",
				Namespace: namespace,
				Labels:    map[string]string{dbv1alpha1.WatchedLabel: dbv1alpha1.WatchedValue},
			},
			StringData: map[string]string{"other": "value"},
		}

		err := k8sClient.Create(ctx, adminSecret)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		pgdb := newPostgresDatabase(namespace, "incorrect-key", adminSecret.Name)

		err = k8sClient.Create(ctx, pgdb)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		expectNotReady(ctx, pgdb, dbv1alpha1.ReasonIncorrectResource)
		expectEvent(ctx, pgdb, corev1.EventTypeWarning, dbv1alpha1.EventReasonAdminSecretIncorrectKey)
		expectNoConnectionSecret(ctx, pgdb)
	})
})

func newPostgresDatabase(namespace, name, adminSecretName string) *dbv1alpha1.PostgresDatabase {
	return &dbv1alpha1.PostgresDatabase{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec: dbv1alpha1.PostgresDatabaseSpec{
			Database: "app_db",
			External: dbv1alpha1.ExternalSpec{
				AdminSecretRef: dbv1alpha1.SecretKeyRef{Name: adminSecretName, Key: "url"},
			},
		},
	}
}

func expectNotReady(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase, reason string) {
	gomega.Eventually(ctx, func(g gomega.Gomega) {
		got := getPostgresDatabase(ctx, g, pgdb)

		ready := meta.FindStatusCondition(got.Status.Conditions, dbv1alpha1.ConditionReady)
		g.Expect(ready).NotTo(gomega.BeNil())
		g.Expect(ready.Status).To(gomega.Equal(metav1.ConditionFalse))
		g.Expect(ready.Reason).To(gomega.Equal(reason))
	}).Should(gomega.Succeed())
}

func expectEvent(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase, eventType, reason string) {
	gomega.Eventually(ctx, func(g gomega.Gomega) {
		g.Expect(eventsOfType(ctx, g, pgdb, eventType, reason)).To(gomega.Not(gomega.BeEmpty()))
	}).Should(gomega.Succeed())
}

func expectNoConnectionSecret(ctx context.Context, pgdb *dbv1alpha1.PostgresDatabase) {
	connectionSecret := &corev1.Secret{}

	err := k8sClient.Get(ctx, types.NamespacedName{Namespace: pgdb.Namespace, Name: pgdb.Name + "-connection"},
		connectionSecret)
	gomega.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue())
}

func getPostgresDatabase(ctx context.Context, g gomega.Gomega, pgdb *dbv1alpha1.PostgresDatabase) *dbv1alpha1.PostgresDatabase {
	got := &dbv1alpha1.PostgresDatabase{}

	err := k8sClient.Get(ctx, client.ObjectKeyFromObject(pgdb), got)
	g.Expect(err).NotTo(gomega.HaveOccurred())

	return got
}

func eventsOfType(
	ctx context.Context, g gomega.Gomega, pgdb *dbv1alpha1.PostgresDatabase, eventType, reason string,
) []eventsv1.Event {
	list := &eventsv1.EventList{}

	err := k8sClient.List(ctx, list, client.InNamespace(pgdb.Namespace))
	g.Expect(err).NotTo(gomega.HaveOccurred())

	var matched []eventsv1.Event

	for _, e := range list.Items {
		if e.Regarding.Name == pgdb.Name && e.Type == eventType && e.Reason == reason {
			matched = append(matched, e)
		}
	}

	return matched
}
