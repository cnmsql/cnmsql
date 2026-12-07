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
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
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
	if len(control.altered) != 1 {
		t.Fatalf("AlterUser calls = %d, want 1", len(control.altered))
	}
	if alt := control.altered[0]; alt.Name != poolerMonitorUser || alt.Host != "%" ||
		alt.Password == nil || *alt.Password != password {
		t.Errorf("AlterUser request = %+v, want the Secret's password", alt)
	}
	if got := string(secret.Data["enabled"]); got != "true" {
		t.Errorf("enabled = %q, want true once the first reconcile applied the account", got)
	}
	created, altered, listed := len(control.created), len(control.altered), control.listUsersCalls

	reconcilePooler(t, r, basePooler())

	if len(control.created) != created || len(control.altered) != altered {
		t.Errorf("second reconcile called CreateUser %d / AlterUser %d times, want none",
			len(control.created)-created, len(control.altered)-altered)
	}
	if control.listUsersCalls != listed {
		t.Errorf("second reconcile within the check interval called ListUsers %d times, want none",
			control.listUsersCalls-listed)
	}
	after := &corev1.Secret{}
	if err := r.Get(ctx, key, after); err != nil {
		t.Fatal(err)
	}
	if string(after.Data["password"]) != password {
		t.Error("monitor password rotated by reconcile")
	}
	if got := string(after.Data["enabled"]); got != "true" {
		t.Errorf("enabled = %q once the account exists, want true", got)
	}
}

func TestPoolerMonitorAccountReappliedWhenMissing(t *testing.T) {
	t.Parallel()
	control := &fakePoolerControl{}
	r := poolerReconciler(t, basePooler(), poolerTestCluster(), poolerInstancePod("demo-1", rolePrimary, true))
	r.ControlClient = control
	clock := newTestClock(r)
	reconcilePooler(t, r, basePooler())

	// Someone dropped the account: within the check interval nothing looks.
	control.mu.Lock()
	control.users = nil
	control.mu.Unlock()
	clock.Advance(poolerMonitorCheckInterval - time.Second)
	reconcilePooler(t, r, basePooler())
	if len(control.created) != 1 || control.listUsersCalls != 1 {
		t.Fatalf("CreateUser %d / ListUsers %d before the interval, want 1 / 1",
			len(control.created), control.listUsersCalls)
	}

	// Once it elapses, the check finds it missing and creates it again.
	clock.Advance(time.Second)
	reconcilePooler(t, r, basePooler())
	if len(control.created) != 2 || control.listUsersCalls != 2 {
		t.Errorf("CreateUser %d / ListUsers %d after the interval, want 2 / 2",
			len(control.created), control.listUsersCalls)
	}
}

func TestPoolerMonitorAccountReplicaCluster(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := poolerTestCluster()
	cluster.Spec.Replica = &mysqlv1alpha1.ReplicaClusterConfiguration{Enabled: new(true)}
	control := &fakePoolerControl{}
	r := poolerReconciler(t, basePooler(), cluster, poolerInstancePod("demo-1", rolePrimary, true))
	r.ControlClient = control

	reconcilePooler(t, r, basePooler())

	secret := &corev1.Secret{}
	key := types.NamespacedName{Namespace: "default", Name: scheduledTestCluster + "-pooler-monitor"}
	if err := r.Get(ctx, key, secret); err != nil {
		t.Fatalf("monitor Secret must exist on a replica cluster: %v", err)
	}
	if len(secret.Data["password"]) == 0 || string(secret.Data["enabled"]) != "false" {
		t.Errorf("replica cluster monitor Secret data = %v, want a password and enabled false", secret.Data)
	}
	if len(control.created) != 0 || len(control.altered) != 0 || control.listUsersCalls != 0 {
		t.Errorf("replica cluster sent SQL: create %d alter %d list %d",
			len(control.created), len(control.altered), control.listUsersCalls)
	}

	// Promotion: the next reconcile creates the account and enables it.
	latest := &mysqlv1alpha1.Cluster{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(cluster), latest); err != nil {
		t.Fatal(err)
	}
	latest.Spec.Replica = nil
	if err := r.Update(ctx, latest); err != nil {
		t.Fatal(err)
	}
	reconcilePooler(t, r, basePooler())

	if len(control.created) != 1 || len(control.altered) != 1 {
		t.Fatalf("after promotion CreateUser %d / AlterUser %d, want 1 / 1", len(control.created), len(control.altered))
	}
	if err := r.Get(ctx, key, secret); err != nil {
		t.Fatal(err)
	}
	if string(secret.Data["enabled"]) != "true" || *control.altered[0].Password != string(secret.Data["password"]) {
		t.Errorf("after promotion enabled = %q", secret.Data["enabled"])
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

func TestPasswordFingerprint(t *testing.T) {
	fp, err := newPasswordFingerprint("s3cret")
	if err != nil {
		t.Fatalf("newPasswordFingerprint: %v", err)
	}
	if strings.Contains(fp, "s3cret") {
		t.Fatalf("fingerprint %q reveals the password", fp)
	}
	if !passwordFingerprintMatches(fp, "s3cret") {
		t.Fatalf("fingerprint %q does not match its password", fp)
	}
	if passwordFingerprintMatches(fp, "other") {
		t.Fatalf("fingerprint %q matches another password", fp)
	}
	again, err := newPasswordFingerprint("s3cret")
	if err != nil {
		t.Fatalf("newPasswordFingerprint: %v", err)
	}
	if again == fp {
		t.Fatalf("two fingerprints of one password share a salt: %q", fp)
	}
	for _, bad := range []string{"", "0123456789abcdef", "pbkdf2-sha256$zz$00", fp + "$x", "md5" + fp[len(passwordFingerprintScheme):]} {
		if passwordFingerprintMatches(bad, "s3cret") {
			t.Fatalf("malformed fingerprint %q matched", bad)
		}
	}
}
