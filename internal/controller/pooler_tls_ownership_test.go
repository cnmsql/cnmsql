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
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
)

// poolerReconcilerCountingSecretPatches is poolerReconciler plus a counter of
// the Patch calls that target Secrets.
func poolerReconcilerCountingSecretPatches(t *testing.T, objs ...client.Object) (*PoolerReconciler, *int) {
	t.Helper()
	scheme := testScheme(t)
	patches := 0
	return &PoolerReconciler{
		Client: fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(objs...).
			WithStatusSubresource(&mysqlv1alpha1.Pooler{}).
			WithIndex(&mysqlv1alpha1.Pooler{}, poolerClusterIndex, poolerClusterName).
			WithInterceptorFuncs(interceptor.Funcs{
				Patch: func(ctx context.Context, c client.WithWatch, obj client.Object,
					patch client.Patch, opts ...client.PatchOption,
				) error {
					if _, ok := obj.(*corev1.Secret); ok {
						patches++
					}
					return c.Patch(ctx, obj, patch, opts...)
				},
			}).
			Build(),
		Scheme:            scheme,
		Recorder:          record.NewFakeRecorder(10),
		OperatorImageName: testOperatorImage,
		PoolerImageName:   defaultPoolerImage,
		ControlClient:     &fakePoolerControl{},
	}, &patches
}

func certManagerSecret(name string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "default",
			Annotations: map[string]string{"cert-manager.io/certificate-name": name},
		},
		Data: map[string][]byte{"tls.crt": []byte("crt"), "tls.key": []byte("key")},
	}
}

func getSecret(t *testing.T, r *PoolerReconciler, name string) *corev1.Secret {
	t.Helper()
	s := &corev1.Secret{}
	if err := r.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: name}, s); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestPoolerTLSSecretsGetOwnerReference(t *testing.T) {
	t.Parallel()
	pooler := basePooler()
	clientSecret := certManagerSecret(pooler.Name + "-client")
	serverSecret := certManagerSecret(pooler.Name + "-server")
	r, patches := poolerReconcilerCountingSecretPatches(t, baseCluster(), pooler, clientSecret, serverSecret)

	reconcilePooler(t, r, pooler)

	for _, name := range []string{clientSecret.Name, serverSecret.Name} {
		got := getSecret(t, r, name)
		if len(got.OwnerReferences) != 1 {
			t.Fatalf("%s ownerReferences = %v, want exactly one", name, got.OwnerReferences)
		}
		ref := got.OwnerReferences[0]
		if ref.Kind != "Pooler" || ref.Name != pooler.Name || ref.UID != pooler.UID {
			t.Errorf("%s ownerReference = %+v", name, ref)
		}
		if ref.Controller == nil || *ref.Controller || ref.BlockOwnerDeletion == nil || !*ref.BlockOwnerDeletion {
			t.Errorf("%s ownerReference flags = controller %v, blockOwnerDeletion %v",
				name, ref.Controller, ref.BlockOwnerDeletion)
		}
		if string(got.Data["tls.key"]) != "key" || string(got.Data["tls.crt"]) != "crt" ||
			got.Annotations["cert-manager.io/certificate-name"] != name {
			t.Errorf("%s data or annotations were modified: %+v", name, got)
		}
	}
	if *patches != 2 {
		t.Errorf("first reconcile secret patches = %d, want 2", *patches)
	}

	*patches = 0
	reconcilePooler(t, r, pooler)
	if *patches != 0 {
		t.Errorf("second reconcile sent %d secret patches, want none", *patches)
	}
	if got := getSecret(t, r, clientSecret.Name); len(got.OwnerReferences) != 1 {
		t.Errorf("ownerReferences after second reconcile = %v", got.OwnerReferences)
	}
}

func TestPoolerUserSuppliedTLSSecretsGetNoOwnerReference(t *testing.T) {
	t.Parallel()
	pooler := basePooler()
	pooler.Spec.Certificates = &mysqlv1alpha1.PoolerCertificates{
		ClientTLSSecret: "my-client",
		ServerTLSSecret: "my-server",
	}
	r, patches := poolerReconcilerCountingSecretPatches(t,
		baseCluster(), pooler, certManagerSecret("my-client"), certManagerSecret("my-server"))

	reconcilePooler(t, r, pooler)

	for _, name := range []string{"my-client", "my-server"} {
		if got := getSecret(t, r, name); len(got.OwnerReferences) != 0 {
			t.Errorf("%s ownerReferences = %v, want none", name, got.OwnerReferences)
		}
	}
	if *patches != 0 {
		t.Errorf("secret patches = %d, want none", *patches)
	}
}

func TestPoolerTLSSecretNotYetIssuedIsNotAnError(t *testing.T) {
	t.Parallel()
	pooler := basePooler()
	r, patches := poolerReconcilerCountingSecretPatches(t, baseCluster(), pooler)

	reconcilePooler(t, r, pooler)

	if *patches != 0 {
		t.Errorf("secret patches = %d, want none", *patches)
	}
}
