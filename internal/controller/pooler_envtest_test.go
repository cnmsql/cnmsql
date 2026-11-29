/*
Copyright 2026 The CNMSQL - CloudNative for MySQL Authors.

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
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
)

// The fake client applies no API-server defaults, so only a real API server
// shows whether reconciling an unchanged Pooler rewrites its Deployment. The
// API server turns a no-op Update into no write (the resourceVersion stays),
// so the spec counts the Update requests the reconciler sends instead.
var _ = Describe("Pooler reconcile against the API server", func() {
	It("does not update the Deployment or Service of an unchanged Pooler", func() {
		cluster := baseCluster()
		cluster.Name = "pooler-envtest"
		Expect(k8sClient.Create(ctx, cluster)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, cluster) })

		two := int32(2)
		pooler := &mysqlv1alpha1.Pooler{
			ObjectMeta: metav1.ObjectMeta{Name: "pooler-envtest", Namespace: "default"},
			Spec: mysqlv1alpha1.PoolerSpec{
				Cluster:   mysqlv1alpha1.LocalObjectReference{Name: cluster.Name},
				Instances: &two,
				// cert-manager is not installed in envtest.
				Certificates: &mysqlv1alpha1.PoolerCertificates{
					ServerTLSSecret: "pooler-envtest-server",
					ClientTLSSecret: "pooler-envtest-client",
				},
			},
		}
		Expect(k8sClient.Create(ctx, pooler)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, pooler) })

		counting := &updateCountingClient{Client: k8sClient, updates: map[string]int{}}
		updates := counting.updates
		r := &PoolerReconciler{
			Client:            counting,
			Scheme:            scheme.Scheme,
			Recorder:          record.NewFakeRecorder(10),
			OperatorImageName: testOperatorImage,
		}
		key := types.NamespacedName{Namespace: pooler.Namespace, Name: pooler.Name}
		req := ctrl.Request{NamespacedName: key}

		_, err := r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		deploy := &appsv1.Deployment{}
		Expect(k8sClient.Get(ctx, key, deploy)).To(Succeed())
		svc := &corev1.Service{}
		Expect(k8sClient.Get(ctx, key, svc)).To(Succeed())

		clear(updates)
		_, err = r.Reconcile(ctx, req)
		Expect(err).NotTo(HaveOccurred())
		Expect(updates).To(BeEmpty(), "unchanged reconcile sent updates")
		after := &appsv1.Deployment{}
		Expect(k8sClient.Get(ctx, key, after)).To(Succeed())
		Expect(after.ResourceVersion).To(Equal(deploy.ResourceVersion), "Deployment rewritten by an unchanged reconcile")
		svcAfter := &corev1.Service{}
		Expect(k8sClient.Get(ctx, key, svcAfter)).To(Succeed())
		Expect(svcAfter.ResourceVersion).To(Equal(svc.ResourceVersion), "Service rewritten by an unchanged reconcile")
	})
})

// updateCountingClient counts Update requests by object type.
type updateCountingClient struct {
	client.Client
	updates map[string]int
}

func (c *updateCountingClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	c.updates[fmt.Sprintf("%T", obj)]++
	return c.Client.Update(ctx, obj, opts...)
}
