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
)

func TestPoolerMonitorAccountCreatedOnce(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := poolerTestCluster()
	control := &fakePoolerControl{}
	r := poolerReconciler(t, basePooler(), cluster, poolerInstancePod("demo-1", rolePrimary, true))
	r.ControlClient = control

	reconcilePooler(t, r, basePooler())

	secret := &corev1.Secret{}
	key := types.NamespacedName{Namespace: "default", Name: scheduledTestCluster + "-pooler-monitor"}
	if err := r.Get(ctx, key, secret); err != nil {
		t.Fatalf("monitor Secret: %v", err)
	}
	password := string(secret.Data["password"])
	if password == "" || string(secret.Data["username"]) != poolerMonitorUser {
		t.Fatalf("monitor Secret data = %v", secret.Data)
	}
	if !metav1.IsControlledBy(secret, cluster) {
		t.Errorf("monitor Secret owners = %+v, want the Cluster", secret.OwnerReferences)
	}
	if len(control.created) != 1 {
		t.Fatalf("CreateUser calls = %d, want 1", len(control.created))
	}
	req := control.created[0]
	if req.Name != poolerMonitorUser || req.Host != "%" || req.Password != password ||
		len(req.Privileges) != 0 || req.Superuser {
		t.Errorf("CreateUser request = %+v", req)
	}
	created, altered := len(control.created), len(control.altered)

	reconcilePooler(t, r, basePooler())

	if len(control.created) != created || len(control.altered) != altered {
		t.Errorf("second reconcile called CreateUser %d / AlterUser %d times, want none",
			len(control.created)-created, len(control.altered)-altered)
	}
	after := &corev1.Secret{}
	if err := r.Get(ctx, key, after); err != nil {
		t.Fatal(err)
	}
	if string(after.Data["password"]) != password {
		t.Error("monitor password rotated by reconcile")
	}
}

func TestPoolerMonitorAccountReappliedWhenMissing(t *testing.T) {
	t.Parallel()
	control := &fakePoolerControl{}
	r := poolerReconciler(t, basePooler(), poolerTestCluster(), poolerInstancePod("demo-1", rolePrimary, true))
	r.ControlClient = control
	reconcilePooler(t, r, basePooler())

	// Someone dropped the account: the next reconcile creates it again.
	control.mu.Lock()
	control.users = nil
	control.mu.Unlock()
	reconcilePooler(t, r, basePooler())

	if len(control.created) != 2 {
		t.Errorf("CreateUser calls = %d, want 2", len(control.created))
	}
}

func TestPoolerMonitorAccountWaitsForPrimary(t *testing.T) {
	t.Parallel()
	cluster := poolerTestCluster()
	cluster.Status.CurrentPrimary = ""
	cluster.Status.TargetPrimary = ""
	control := &fakePoolerControl{}
	r := poolerReconciler(t, basePooler(), cluster)
	r.ControlClient = control

	reconcilePooler(t, r, basePooler())

	if len(control.created) != 0 || len(control.altered) != 0 {
		t.Errorf("account applied without a primary: %+v %+v", control.created, control.altered)
	}
	if err := r.Get(context.Background(), types.NamespacedName{Namespace: "default",
		Name: scheduledTestCluster + "-pooler-monitor"}, &corev1.Secret{}); err != nil {
		t.Errorf("monitor Secret must exist before the Deployment mounts it: %v", err)
	}
}
