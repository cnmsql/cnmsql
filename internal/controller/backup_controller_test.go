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
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/backupworker"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/objectstore"
)

// listBackupArchive is the S3 LIST response for a single backup's archive
// directory: the xbstream and its metadata.json.
const listBackupArchive = `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>override-backups</Name><Prefix>manual/demo/backup-sample/backup-sample-123/</Prefix>
  <KeyCount>2</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>
  <Contents><Key>manual/demo/backup-sample/backup-sample-123/backup.xbstream</Key><Size>42</Size></Contents>
  <Contents><Key>manual/demo/backup-sample/backup-sample-123/metadata.json</Key><Size>10</Size></Contents>
</ListBucketResult>`

// demoPrimaryInstance is the conventional primary instance name used across
// the controller unit tests.
const demoPrimaryInstance = "demo-1"

// testBackupID is the conventional recorded backup id used across the backup
// controller unit tests.
const testBackupID = "backup-sample-123"

// Shared literals used by the jobTemplate tests, extracted to satisfy goconst.
const (
	testNodeSSD    = "ssd"
	testBackupNote = "nightly"
)

func baseBackupCluster() *mysqlv1alpha1.Cluster {
	cluster := baseCluster()
	cluster.Status.CurrentPrimary = demoPrimaryInstance
	cluster.Status.Image = "ghcr.io/cnmsql/cnmsql-instance:8.4"
	cluster.Spec.Backup = &mysqlv1alpha1.BackupConfiguration{
		ObjectStore: &mysqlv1alpha1.S3ObjectStore{
			Bucket: "cluster-backups",
			Path:   "clusters",
			Credentials: mysqlv1alpha1.S3Credentials{
				AccessKeyID:     &mysqlv1alpha1.SecretKeySelector{Name: "cluster-s3", Key: "access"},
				SecretAccessKey: &mysqlv1alpha1.SecretKeySelector{Name: "cluster-s3", Key: "secret"},
			},
		},
	}
	return cluster
}

func baseBackup() *mysqlv1alpha1.Backup {
	return &mysqlv1alpha1.Backup{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "backup-sample",
			Namespace: "default",
		},
		Spec: mysqlv1alpha1.BackupSpec{
			Cluster: mysqlv1alpha1.LocalObjectReference{Name: "demo"},
		},
	}
}

// reconcileBackup runs a single reconcile pass and returns its result.
func reconcileBackup(t *testing.T, r *BackupReconciler, backup *mysqlv1alpha1.Backup) ctrl.Result {
	t.Helper()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: backup.Namespace, Name: backup.Name}}
	result, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func readyReplicaPod() *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "demo-2",
			Namespace: "default",
			Labels: map[string]string{
				clusterLabel: "demo",
				roleLabel:    roleReplica,
			},
		},
		Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{
			Type:   corev1.PodReady,
			Status: corev1.ConditionTrue,
		}}},
	}
}

func TestBackupReconcileCreatesWorkerJobFromClusterObjectStore(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	cluster := baseBackupCluster()
	cluster.UID = testClusterUID
	backup := baseBackup()
	reconciler := &BackupReconciler{
		Client: fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&mysqlv1alpha1.Backup{}).
			WithObjects(s3CredentialsSecret(), cluster, backup, readyReplicaPod()).
			Build(),
		Scheme: scheme,
	}

	result := reconcileBackup(t, reconciler, backup)
	if result.RequeueAfter != provisioningRequeue {
		t.Fatalf("requeue = %s, want %s", result.RequeueAfter, provisioningRequeue)
	}

	job := &batchv1.Job{}
	if err := reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "backup-sample-backup"}, job); err != nil {
		t.Fatal(err)
	}
	container := job.Spec.Template.Spec.Containers[0]
	if container.Image != "ghcr.io/cnmsql/cnmsql-instance:8.4" {
		t.Fatalf("worker image = %q", container.Image)
	}
	args := strings.Join(container.Args, " ")
	for _, want := range []string{
		"instance backup upload",
		"--source-manager-url=https://demo-2.default.svc:8080/cluster/backup",
		"--bucket=cluster-backups",
		"--archive-key=clusters/demo/backup-sample/",
		"--sha256",
		// Stamped in the manifest so retention can prove the store is ours.
		"--cluster-uid=" + testClusterUID,
	} {
		if !strings.Contains(args, want) {
			t.Fatalf("worker args missing %q:\n%s", want, args)
		}
	}

	updated := &mysqlv1alpha1.Backup{}
	if err := reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "backup-sample"}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.Phase != mysqlv1alpha1.BackupPhaseRunning {
		t.Fatalf("phase = %q", updated.Status.Phase)
	}
	if updated.Status.InstanceName != "demo-2" {
		t.Fatalf("instance = %q", updated.Status.InstanceName)
	}
	if updated.Status.JobName != "backup-sample-backup" {
		t.Fatalf("jobName = %q", updated.Status.JobName)
	}
	if !strings.HasPrefix(updated.Status.DestinationPath, "s3://cluster-backups/clusters/demo/backup-sample/") {
		t.Fatalf("destination = %q", updated.Status.DestinationPath)
	}
	if cond := apimeta.FindStatusCondition(updated.Status.Conditions, mysqlv1alpha1.ConditionProgressing); cond == nil || cond.Status != metav1.ConditionTrue {
		t.Fatalf("progressing condition = %#v", cond)
	}
}

// The worker sizes its multipart parts for the data volume, so a stream larger
// than the default part size allows (~625GiB) still uploads whole.
func TestBackupWorkerJobCarriesTheDataVolumeSize(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	cluster := baseBackupCluster()
	cluster.Spec.Storage.Size = "1Ti"
	backup := baseBackup()
	reconciler := &BackupReconciler{
		Client: fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&mysqlv1alpha1.Backup{}).
			WithObjects(s3CredentialsSecret(), cluster, backup, readyReplicaPod()).
			Build(),
		Scheme: scheme,
	}
	reconcileBackup(t, reconciler, backup)

	job := &batchv1.Job{}
	if err := reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "backup-sample-backup"}, job); err != nil {
		t.Fatal(err)
	}
	args := strings.Join(job.Spec.Template.Spec.Containers[0].Args, " ")
	if want := "--expected-size-bytes=1099511627776"; !strings.Contains(args, want) {
		t.Fatalf("worker args missing %q:\n%s", want, args)
	}
}

// The API server creates the worker Job asynchronously, so the read that
// follows the create can miss it. That must requeue, not error out and flap the
// Backup back to Failed.
func TestBackupReconcileRequeuesWhenWorkerJobNotVisibleYet(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	cluster := baseBackupCluster()
	backup := baseBackup()
	reconciler := &BackupReconciler{
		Client: fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&mysqlv1alpha1.Backup{}).
			WithObjects(s3CredentialsSecret(), cluster, backup, readyReplicaPod()).
			WithInterceptorFuncs(interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*batchv1.Job); ok {
						return apierrors.NewNotFound(batchv1.Resource("jobs"), key.Name)
					}
					return c.Get(ctx, key, obj, opts...)
				},
			}).
			Build(),
		Scheme: scheme,
	}

	result := reconcileBackup(t, reconciler, backup)
	if result.RequeueAfter != provisioningRequeue {
		t.Fatalf("requeue = %s, want %s", result.RequeueAfter, provisioningRequeue)
	}

	updated := &mysqlv1alpha1.Backup{}
	if err := reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "backup-sample"}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.Phase != mysqlv1alpha1.BackupPhaseRunning {
		t.Fatalf("phase = %q, want %q", updated.Status.Phase, mysqlv1alpha1.BackupPhaseRunning)
	}
}

func TestBackupSpecObjectStoreOverridesCluster(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	cluster := baseBackupCluster()
	backup := baseBackup()
	backup.Spec.ObjectStore = &mysqlv1alpha1.S3ObjectStore{
		Bucket: "override-backups",
		Path:   "manual",
		Credentials: mysqlv1alpha1.S3Credentials{
			AccessKeyID:     &mysqlv1alpha1.SecretKeySelector{Name: "override-s3", Key: "access"},
			SecretAccessKey: &mysqlv1alpha1.SecretKeySelector{Name: "override-s3", Key: "secret"},
		},
	}
	reconciler := &BackupReconciler{
		Client: fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&mysqlv1alpha1.Backup{}).
			WithObjects(s3CredentialsSecret(), overrideCredentialsSecret(), cluster, backup).
			Build(),
		Scheme: scheme,
	}

	reconcileBackup(t, reconciler, backup)

	job := &batchv1.Job{}
	if err := reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "backup-sample-backup"}, job); err != nil {
		t.Fatal(err)
	}
	args := strings.Join(job.Spec.Template.Spec.Containers[0].Args, " ")
	if !strings.Contains(args, "--bucket=override-backups") || !strings.Contains(args, "--archive-key=manual/demo/backup-sample/") {
		t.Fatalf("worker args did not use override object store:\n%s", args)
	}
}

func TestBackupPrimaryTargetUsesCurrentPrimary(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	cluster := baseBackupCluster()
	backup := baseBackup()
	backup.Spec.Target = mysqlv1alpha1.BackupTargetPrimary
	reconciler := &BackupReconciler{
		Client: fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&mysqlv1alpha1.Backup{}).
			WithObjects(s3CredentialsSecret(), cluster, backup, readyReplicaPod()).
			Build(),
		Scheme: scheme,
	}

	reconcileBackup(t, reconciler, backup)

	updated := &mysqlv1alpha1.Backup{}
	if err := reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "backup-sample"}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.InstanceName != demoPrimaryInstance {
		t.Fatalf("instance = %q, want primary", updated.Status.InstanceName)
	}
}

func TestRecoveryBootstrapRestoresPrimaryFromObjectStore(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	cluster := baseBackupCluster()
	cluster.Spec.Bootstrap = &mysqlv1alpha1.BootstrapConfiguration{
		Recovery: &mysqlv1alpha1.BootstrapRecovery{
			Backup: &mysqlv1alpha1.LocalObjectReference{Name: "backup-sample"},
		},
	}

	backup := baseBackup()
	backup.Status = mysqlv1alpha1.BackupStatus{
		Phase:    mysqlv1alpha1.BackupPhaseCompleted,
		BackupID: testBackupID,
	}

	reconciler := &ClusterReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(s3CredentialsSecret(), cluster, backup).Build(),
		Scheme: scheme,
	}

	plan, err := reconciler.buildPlan(context.Background(), cluster)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Recovery == nil {
		t.Fatal("plan.Recovery should be set for a recovery bootstrap")
	}
	wantKey := "clusters/demo/backup-sample/backup-sample-123/backup.xbstream"
	if plan.Recovery.Bucket != "cluster-backups" || plan.Recovery.ArchiveKey != wantKey {
		t.Fatalf("recovery target = %s/%s", plan.Recovery.Bucket, plan.Recovery.ArchiveKey)
	}

	inst := plan.instanceFor(cluster, 1)
	job, err := reconciler.bootstrapJob(cluster, plan, inst, reconciler.bootstrapModeFor(cluster, plan, inst), instancePVC(cluster, inst.PVCName))
	if err != nil {
		t.Fatal(err)
	}
	main := job.Spec.Template.Spec.Containers[0]
	initArgs := strings.Join(main.Args, " ")
	for _, want := range []string{
		"instance restore",
		"--bucket=cluster-backups",
		"--archive-key=" + wantKey,
		"--metadata-key=clusters/demo/backup-sample/backup-sample-123/metadata.json",
	} {
		if !strings.Contains(initArgs, want) {
			t.Fatalf("restore args missing %q:\n%s", want, initArgs)
		}
	}
	if strings.Contains(initArgs, "instance initdb") {
		t.Fatalf("recovery primary must not run initdb: %s", initArgs)
	}

	// The recovering primary's restore Job carries the object-store creds.
	var hasEndpoint, hasAccessKey bool
	for _, env := range main.Env {
		switch env.Name {
		case "cnmsql_S3_ENDPOINT":
			hasEndpoint = true
		case "cnmsql_S3_ACCESS_KEY_ID":
			hasAccessKey = true
		}
	}
	if !hasEndpoint || !hasAccessKey {
		t.Fatalf("recovery restore Job missing S3 env (endpoint=%t accessKey=%t)", hasEndpoint, hasAccessKey)
	}

	// Instance containers read no passwords at all: the bootstrap worker must
	// not reference the app password Secret, whatever the bootstrap mode.
	for _, env := range main.Env {
		if env.Name == "MYSQL_APP_PASSWORD" {
			t.Fatal("recovery bootstrap Job must not reference the app password secret")
		}
	}

	// A replica still clones from the primary via join, not restore.
	replica := plan.instanceFor(cluster, 2)
	replicaJob, err := reconciler.bootstrapJob(cluster, plan, replica, reconciler.bootstrapModeFor(cluster, plan, replica), instancePVC(cluster, replica.PVCName))
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(replicaJob.Spec.Template.Spec.Containers[0].Args, " "); !strings.Contains(got, "instance join") {
		t.Fatalf("replica should join the primary, got: %s", got)
	}
}

func TestRecoveryBootstrapAppliesJobTemplateResources(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	cluster := baseBackupCluster()
	cluster.Spec.Bootstrap = &mysqlv1alpha1.BootstrapConfiguration{
		Recovery: &mysqlv1alpha1.BootstrapRecovery{
			Backup: &mysqlv1alpha1.LocalObjectReference{Name: "backup-sample"},
		},
	}
	// The restore Job is memory-hungry; size it via the cluster-level backup
	// job template. Scheduling fields on the template are not applied to
	// instance bootstrap Jobs: they follow the instance's scheduling.
	cluster.Spec.Backup.JobTemplate = &mysqlv1alpha1.BackupJobTemplate{
		Resources: corev1.ResourceRequirements{
			Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("4Gi")},
		},
		NodeSelector: map[string]string{"disk": testNodeSSD},
	}

	backup := baseBackup()
	backup.Status = mysqlv1alpha1.BackupStatus{
		Phase:    mysqlv1alpha1.BackupPhaseCompleted,
		BackupID: testBackupID,
	}

	reconciler := &ClusterReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(s3CredentialsSecret(), cluster, backup).Build(),
		Scheme: scheme,
	}

	plan, err := reconciler.buildPlan(context.Background(), cluster)
	if err != nil {
		t.Fatal(err)
	}
	inst := plan.instanceFor(cluster, 1)
	job, err := reconciler.bootstrapJob(cluster, plan, inst, reconciler.bootstrapModeFor(cluster, plan, inst), instancePVC(cluster, inst.PVCName))
	if err != nil {
		t.Fatal(err)
	}

	main := job.Spec.Template.Spec.Containers[0]
	if got := main.Resources.Limits.Memory().String(); got != "4Gi" {
		t.Fatalf("restore Job memory limit = %s, want 4Gi", got)
	}
	// The Job's scheduling follows the instance, not the backup template.
	if job.Spec.Template.Spec.NodeSelector["disk"] == testNodeSSD {
		t.Fatal("backup template nodeSelector must not leak onto the instance's bootstrap job")
	}
}

func TestRecoveryBootstrapPITRTargetReplaysBinlogs(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	cluster := baseBackupCluster()
	// Fresh recovery: no primary established yet.
	cluster.Status.CurrentPrimary = ""
	immediate := false
	cluster.Spec.Bootstrap = &mysqlv1alpha1.BootstrapConfiguration{
		Recovery: &mysqlv1alpha1.BootstrapRecovery{
			Backup: &mysqlv1alpha1.LocalObjectReference{Name: "backup-sample"},
			RecoveryTarget: &mysqlv1alpha1.RecoveryTarget{
				TargetTime:      "2026-06-12T10:30:00Z",
				TargetImmediate: &immediate,
			},
		},
	}

	backup := baseBackup()
	backup.Status = mysqlv1alpha1.BackupStatus{
		Phase:    mysqlv1alpha1.BackupPhaseCompleted,
		BackupID: testBackupID,
	}

	reconciler := &ClusterReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(s3CredentialsSecret(), cluster, backup).Build(),
		Scheme: scheme,
	}

	plan, err := reconciler.buildPlan(context.Background(), cluster)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Recovery == nil || !plan.Recovery.HasTarget {
		t.Fatal("plan.Recovery.HasTarget should be set for a recovery with a target")
	}
	if plan.Recovery.SourceCluster != cluster.Name {
		t.Fatalf("source cluster = %q, want %q", plan.Recovery.SourceCluster, cluster.Name)
	}

	inst := plan.instanceFor(cluster, 1)
	job, err := reconciler.bootstrapJob(cluster, plan, inst, reconciler.bootstrapModeFor(cluster, plan, inst), instancePVC(cluster, inst.PVCName))
	if err != nil {
		t.Fatal(err)
	}
	main := job.Spec.Template.Spec.Containers[0]
	initArgs := strings.Join(main.Args, " ")
	for _, want := range []string{
		"instance restore",
		"--source-cluster=demo",
		"--target-time=2026-06-12T10:30:00Z",
	} {
		if !strings.Contains(initArgs, want) {
			t.Fatalf("PITR restore args missing %q:\n%s", want, initArgs)
		}
	}
	if strings.Contains(initArgs, "--target-immediate") {
		t.Fatalf("targetImmediate=false must not emit the flag: %s", initArgs)
	}

	// The bucket/path env the replay worker needs to rebuild binlog keys.
	var hasBucket, hasPath bool
	for _, env := range main.Env {
		switch env.Name {
		case "cnmsql_S3_BUCKET":
			hasBucket = env.Value == "cluster-backups"
		case "cnmsql_S3_PATH":
			hasPath = env.Value == "clusters"
		}
	}
	if !hasBucket || !hasPath {
		t.Fatalf("recovery restore Job missing bucket/path env (bucket=%t path=%t)", hasBucket, hasPath)
	}
}

func TestRecoveryBootstrapWaitsForCompletedBackup(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	cluster := baseBackupCluster()
	cluster.Spec.Bootstrap = &mysqlv1alpha1.BootstrapConfiguration{
		Recovery: &mysqlv1alpha1.BootstrapRecovery{
			Backup: &mysqlv1alpha1.LocalObjectReference{Name: "backup-sample"},
		},
	}
	backup := baseBackup()
	backup.Status.Phase = mysqlv1alpha1.BackupPhaseRunning

	reconciler := &ClusterReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster, backup).Build(),
		Scheme: scheme,
	}
	if _, err := reconciler.buildPlan(context.Background(), cluster); err == nil {
		t.Fatal("buildPlan should fail while the recovery backup is not completed")
	}
}

func TestRecoveryBootstrapRejectsLogicalBackup(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	cluster := baseBackupCluster()
	cluster.Spec.Bootstrap = &mysqlv1alpha1.BootstrapConfiguration{
		Recovery: &mysqlv1alpha1.BootstrapRecovery{
			Backup: &mysqlv1alpha1.LocalObjectReference{Name: "backup-sample"},
		},
	}
	backup := baseBackup()
	backup.Spec.Method = mysqlv1alpha1.BackupMethodLogical
	backup.Status.Phase = mysqlv1alpha1.BackupPhaseCompleted
	backup.Status.Method = mysqlv1alpha1.BackupMethodLogical
	backup.Status.BackupID = testBackupID

	reconciler := &ClusterReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(cluster, backup).Build(),
		Scheme: scheme,
	}
	_, err := reconciler.buildPlan(context.Background(), cluster)
	if err == nil || !strings.Contains(err.Error(), "LogicalBackupNotRecoverable") ||
		!strings.Contains(err.Error(), "initdb.import") {
		t.Fatalf("err = %v, want LogicalBackupNotRecoverable pointing at initdb.import", err)
	}
}

func TestBackupFailsWithoutObjectStore(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	cluster := baseBackupCluster()
	cluster.Spec.Backup = nil
	backup := baseBackup()
	reconciler := &BackupReconciler{
		Client: fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&mysqlv1alpha1.Backup{}).
			WithObjects(cluster, backup).
			Build(),
		Scheme: scheme,
	}

	reconcileBackup(t, reconciler, backup)

	updated := &mysqlv1alpha1.Backup{}
	if err := reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "backup-sample"}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.Phase != mysqlv1alpha1.BackupPhaseFailed {
		t.Fatalf("phase = %q", updated.Status.Phase)
	}
	if !strings.Contains(updated.Status.Error, "objectStore") {
		t.Fatalf("error = %q", updated.Status.Error)
	}
}

func TestBackupDeleteWithFinalizerCleansObjectStore(t *testing.T) {
	t.Parallel()

	// Deletes can arrive concurrently.
	var mu sync.Mutex
	var deleted []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			mu.Lock()
			deleted = append(deleted, r.URL.Path)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
			return
		}
		_, _ = w.Write([]byte(listBackupArchive))
	}))
	defer server.Close()

	scheme := testScheme(t)
	forcePath := true
	backup := baseBackup()
	backup.Finalizers = []string{backupFinalizer}
	now := metav1.Now()
	backup.DeletionTimestamp = &now
	backup.Status.BackupID = testBackupID
	backup.Spec.ObjectStore = &mysqlv1alpha1.S3ObjectStore{
		Bucket:         "override-backups",
		Path:           "manual",
		Endpoint:       server.URL,
		ForcePathStyle: &forcePath,
		Credentials: mysqlv1alpha1.S3Credentials{
			AccessKeyID:     &mysqlv1alpha1.SecretKeySelector{Name: "override-s3", Key: "access"},
			SecretAccessKey: &mysqlv1alpha1.SecretKeySelector{Name: "override-s3", Key: "secret"},
		},
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "override-s3", Namespace: "default", Labels: map[string]string{objectstore.CredentialsSecretLabel: "true"}},
		Data:       map[string][]byte{"access": []byte("key"), "secret": []byte("secret")},
	}
	reconciler := &BackupReconciler{
		Client: fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&mysqlv1alpha1.Backup{}).
			WithObjects(backup, secret).
			Build(),
		Scheme: scheme,
	}

	reconcileBackup(t, reconciler, backup)

	mu.Lock()
	defer mu.Unlock()
	if len(deleted) != 2 {
		t.Fatalf("expected 2 object deletions, got %d: %v", len(deleted), deleted)
	}
	for _, want := range []string{"backup.xbstream", "metadata.json"} {
		if !strings.Contains(strings.Join(deleted, " "), want) {
			t.Fatalf("cleanup did not delete %q, deleted=%v", want, deleted)
		}
	}

	// The finalizer released, so the object is gone.
	got := &mysqlv1alpha1.Backup{}
	err := reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "backup-sample"}, got)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("backup should be deleted after cleanup, got err=%v finalizers=%v", err, got.Finalizers)
	}
}

func TestBackupJobTTLSeconds(t *testing.T) {
	t.Parallel()

	dur := func(d time.Duration) *metav1.Duration { return &metav1.Duration{Duration: d} }
	const defaultTTL = int32(24 * 60 * 60)

	cases := []struct {
		name string
		ttl  *metav1.Duration
		want int32
	}{
		{"default when unset", nil, defaultTTL},
		{"one hour", dur(time.Hour), 3600},
		{"zero is honoured", dur(0), 0},
		{"negative falls back to default", dur(-time.Second), defaultTTL},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := backupJobTTLSeconds(mysqlv1alpha1.BackupJobTemplate{TTL: tc.ttl})
			if got != tc.want {
				t.Fatalf("backupJobTTLSeconds = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestBackupJobActiveDeadlineSeconds(t *testing.T) {
	t.Parallel()

	dur := func(d time.Duration) *metav1.Duration { return &metav1.Duration{Duration: d} }
	const defaultDeadline = int64(24 * 60 * 60)

	cases := []struct {
		name     string
		deadline *metav1.Duration
		want     *int64
	}{
		{"default when unset", nil, ptr.To(defaultDeadline)},
		{"two hours", dur(2 * time.Hour), new(int64(7200))},
		{"zero disables", dur(0), nil},
		{"sub-second disables", dur(500 * time.Millisecond), nil},
		{"negative falls back to default", dur(-time.Second), ptr.To(defaultDeadline)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := backupJobActiveDeadlineSeconds(mysqlv1alpha1.BackupJobTemplate{ActiveDeadline: tc.deadline})
			if (got == nil) != (tc.want == nil) || (got != nil && *got != *tc.want) {
				t.Fatalf("backupJobActiveDeadlineSeconds = %v, want %v", ptr.Deref(got, -1), ptr.Deref(tc.want, -1))
			}
		})
	}
}

// A worker killed at its active deadline must fail the Backup and say why,
// rather than leave it Running or report a bare "Job failed".
func TestBackupFailsWithJobFailureReason(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	cluster := baseBackupCluster()
	backup := baseBackup()
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "backup-sample-backup", Namespace: "default"},
		Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{
			Type:    batchv1.JobFailed,
			Status:  corev1.ConditionTrue,
			Reason:  "DeadlineExceeded",
			Message: "Job was active longer than specified deadline",
		}}},
	}
	reconciler := &BackupReconciler{
		Client: fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&mysqlv1alpha1.Backup{}).
			WithObjects(s3CredentialsSecret(), cluster, backup, readyReplicaPod(), job).
			Build(),
		Scheme: scheme,
	}

	reconcileBackup(t, reconciler, backup)

	updated := &mysqlv1alpha1.Backup{}
	if err := reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "backup-sample"}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.Phase != mysqlv1alpha1.BackupPhaseFailed {
		t.Fatalf("phase = %q, want %q", updated.Status.Phase, mysqlv1alpha1.BackupPhaseFailed)
	}
	if !strings.Contains(updated.Status.Error, "DeadlineExceeded") {
		t.Fatalf("error = %q, want it to name DeadlineExceeded", updated.Status.Error)
	}
	cond := apimeta.FindStatusCondition(updated.Status.Conditions, mysqlv1alpha1.ConditionDegraded)
	if cond == nil || cond.Reason != "DeadlineExceeded" {
		t.Fatalf("degraded condition = %#v, want reason DeadlineExceeded", cond)
	}
}

// A worker that gave up because its upload stopped making progress reports
// ObjectStoreStalled in its termination message; the Backup must surface that
// reason rather than the Job's generic BackoffLimitExceeded.
func TestBackupFailsWithObjectStoreStalledReason(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	cluster := baseBackupCluster()
	backup := baseBackup()
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "backup-sample-backup", Namespace: "default"},
		Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{
			Type:   batchv1.JobFailed,
			Status: corev1.ConditionTrue,
			Reason: "BackoffLimitExceeded",
		}}},
	}
	msg, err := json.Marshal(backupworker.TerminationMessage{
		Reason:  backupworker.ReasonObjectStoreStalled,
		Message: "backup: upload to the object store made no progress for 5m0s: no bytes moved for 5m0s: context canceled",
	})
	if err != nil {
		t.Fatal(err)
	}
	workerPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "backup-sample-backup-attempt",
			Namespace: "default",
			Labels:    map[string]string{batchv1.JobNameLabel: "backup-sample-backup"},
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: backupWorkerContainer,
				State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					Message: string(msg),
				}},
			}},
		},
	}
	reconciler := &BackupReconciler{
		Client: fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&mysqlv1alpha1.Backup{}).
			WithObjects(s3CredentialsSecret(), cluster, backup, readyReplicaPod(), job, workerPod).
			Build(),
		Scheme: scheme,
	}

	reconcileBackup(t, reconciler, backup)

	updated := &mysqlv1alpha1.Backup{}
	if err := reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "backup-sample"}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.Phase != mysqlv1alpha1.BackupPhaseFailed {
		t.Fatalf("phase = %q, want %q", updated.Status.Phase, mysqlv1alpha1.BackupPhaseFailed)
	}
	cond := apimeta.FindStatusCondition(updated.Status.Conditions, mysqlv1alpha1.ConditionDegraded)
	if cond == nil || cond.Reason != backupworker.ReasonObjectStoreStalled {
		t.Fatalf("degraded condition = %#v, want reason %s", cond, backupworker.ReasonObjectStoreStalled)
	}
	if !strings.Contains(updated.Status.Error, "no bytes moved") {
		t.Fatalf("error = %q, want the worker's stall message", updated.Status.Error)
	}
}

// A failed Backup is terminal: reconciling it again must not flip it back to
// Running (and then Failed again), which would loop on its own status patches.
func TestBackupFailedIsTerminal(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	cluster := baseBackupCluster()
	backup := baseBackup()
	backup.Status = mysqlv1alpha1.BackupStatus{
		Phase:   mysqlv1alpha1.BackupPhaseFailed,
		JobName: "backup-sample-backup",
		Error:   "Backup worker Job failed: BackoffLimitExceeded",
	}
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "backup-sample-backup", Namespace: "default"},
		Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{{
			Type:   batchv1.JobFailed,
			Status: corev1.ConditionTrue,
			Reason: "BackoffLimitExceeded",
		}}},
	}
	reconciler := &BackupReconciler{
		Client: fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&mysqlv1alpha1.Backup{}).
			WithObjects(cluster, backup, readyReplicaPod(), job).
			Build(),
		Scheme: scheme,
	}
	key := types.NamespacedName{Namespace: "default", Name: "backup-sample"}
	before := &mysqlv1alpha1.Backup{}
	if err := reconciler.Get(context.Background(), key, before); err != nil {
		t.Fatal(err)
	}

	reconcileBackup(t, reconciler, backup)

	updated := &mysqlv1alpha1.Backup{}
	if err := reconciler.Get(context.Background(), key, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.Phase != mysqlv1alpha1.BackupPhaseFailed {
		t.Fatalf("phase = %q, want %q", updated.Status.Phase, mysqlv1alpha1.BackupPhaseFailed)
	}
	if updated.ResourceVersion != before.ResourceVersion {
		t.Fatalf("resourceVersion changed %s -> %s, want a failed Backup left untouched", before.ResourceVersion, updated.ResourceVersion)
	}
}

// A worker Job that succeeded but left no readable manifest fails the Backup
// when the manifest is missing or malformed, since no retry fixes that. Any
// other store error (here an access denial) is retried with the Backup still
// Running.
func TestBackupLogicalManifestReadFailures(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name       string
		status     int
		body       string
		wantFailed bool
	}{
		{name: "missing", status: http.StatusNotFound, wantFailed: true},
		{name: "malformed", status: http.StatusOK, body: "not json", wantFailed: true},
		{name: "store error", status: http.StatusForbidden,
			body: `<?xml version="1.0"?><Error><Code>AccessDenied</Code></Error>`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer server.Close()

			reconciler, backup := logicalManifestFixture(t, server.URL)
			req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: backup.Namespace, Name: backup.Name}}
			_, err := reconciler.Reconcile(context.Background(), req)

			updated := &mysqlv1alpha1.Backup{}
			if getErr := reconciler.Get(context.Background(), req.NamespacedName, updated); getErr != nil {
				t.Fatal(getErr)
			}
			if !tc.wantFailed {
				if err == nil {
					t.Fatal("expected the store error to be returned for a retry")
				}
				if updated.Status.Phase != mysqlv1alpha1.BackupPhaseRunning {
					t.Fatalf("phase = %q, want %q", updated.Status.Phase, mysqlv1alpha1.BackupPhaseRunning)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if updated.Status.Phase != mysqlv1alpha1.BackupPhaseFailed {
				t.Fatalf("phase = %q, want %q", updated.Status.Phase, mysqlv1alpha1.BackupPhaseFailed)
			}
			cond := apimeta.FindStatusCondition(updated.Status.Conditions, mysqlv1alpha1.ConditionDegraded)
			if cond == nil || cond.Reason != "ManifestMissing" {
				t.Fatalf("degraded condition = %#v, want reason ManifestMissing", cond)
			}
			if !strings.Contains(updated.Status.Error, "logical.json") {
				t.Fatalf("error = %q, want it to name logical.json", updated.Status.Error)
			}
		})
	}
}

// logicalManifestFixture is a Running logical Backup whose worker Job
// succeeded, with its object store at endpoint.
func logicalManifestFixture(t *testing.T, endpoint string) (*BackupReconciler, *mysqlv1alpha1.Backup) {
	t.Helper()
	scheme := testScheme(t)
	cluster := baseBackupCluster()
	backup := baseBackup()
	backup.Spec.Method = mysqlv1alpha1.BackupMethodLogical
	forcePath := true
	backup.Spec.ObjectStore = &mysqlv1alpha1.S3ObjectStore{
		Bucket:         "override-backups",
		Path:           "manual",
		Endpoint:       endpoint,
		ForcePathStyle: &forcePath,
		Credentials: mysqlv1alpha1.S3Credentials{
			AccessKeyID:     &mysqlv1alpha1.SecretKeySelector{Name: "override-s3", Key: "access"},
			SecretAccessKey: &mysqlv1alpha1.SecretKeySelector{Name: "override-s3", Key: "secret"},
		},
	}
	backup.Status = mysqlv1alpha1.BackupStatus{
		Phase:    mysqlv1alpha1.BackupPhaseRunning,
		BackupID: testBackupID,
		JobName:  "backup-sample-backup",
	}
	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "backup-sample-backup", Namespace: "default"},
		Status:     batchv1.JobStatus{Succeeded: 1},
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "override-s3", Namespace: "default", Labels: map[string]string{objectstore.CredentialsSecretLabel: "true"}},
		Data:       map[string][]byte{"access": []byte("key"), "secret": []byte("secret")},
	}
	reconciler := &BackupReconciler{
		Client: fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&mysqlv1alpha1.Backup{}).
			WithObjects(cluster, backup, readyReplicaPod(), job, secret).
			Build(),
		Scheme: scheme,
	}
	return reconciler, backup
}

func TestResolveBackupJobTemplate(t *testing.T) {
	t.Parallel()

	dur := func(d time.Duration) *metav1.Duration { return &metav1.Duration{Duration: d} }
	cpu := func(s string) corev1.ResourceRequirements {
		return corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(s)}}
	}

	t.Run("backup wins per field, cluster fills the rest", func(t *testing.T) {
		backup := baseBackup()
		backup.Spec.JobTemplate = &mysqlv1alpha1.BackupJobTemplate{
			TTL:          dur(30 * time.Minute),
			NodeSelector: map[string]string{"disk": testNodeSSD},
			Labels:       map[string]string{"team": "backups", "shared": "backup"},
		}
		cluster := baseBackupCluster()
		cluster.Spec.Backup.JobTemplate = &mysqlv1alpha1.BackupJobTemplate{
			TTL:               dur(time.Hour),
			ActiveDeadline:    dur(3 * time.Hour),
			PriorityClassName: "high",
			Resources:         cpu("250m"),
			Labels:            map[string]string{"env": "prod", "shared": "cluster"},
		}

		got := resolveBackupJobTemplate(backup, cluster)

		if got.TTL == nil || got.TTL.Duration != 30*time.Minute {
			t.Fatalf("TTL = %v, want backup's 30m", got.TTL)
		}
		if got.ActiveDeadline == nil || got.ActiveDeadline.Duration != 3*time.Hour {
			t.Fatalf("ActiveDeadline = %v, want cluster's 3h", got.ActiveDeadline)
		}
		if got.NodeSelector["disk"] != testNodeSSD {
			t.Fatalf("NodeSelector = %v, want backup's", got.NodeSelector)
		}
		if got.PriorityClassName != "high" {
			t.Fatalf("PriorityClassName = %q, want cluster's high", got.PriorityClassName)
		}
		if !hasResourceRequirements(got.Resources) {
			t.Fatalf("Resources not inherited from cluster: %v", got.Resources)
		}
		// Labels merge across levels; the Backup's key wins on conflict.
		if got.Labels["team"] != "backups" || got.Labels["env"] != "prod" || got.Labels["shared"] != "backup" {
			t.Fatalf("Labels = %v, want merged with backup winning on 'shared'", got.Labels)
		}
	})

	t.Run("empty when neither sets a template", func(t *testing.T) {
		got := resolveBackupJobTemplate(baseBackup(), baseBackupCluster())
		if got.TTL != nil || got.Labels != nil || got.PriorityClassName != "" {
			t.Fatalf("expected empty template, got %+v", got)
		}
		if ttl := backupJobTTLSeconds(got); ttl != int32(24*60*60) {
			t.Fatalf("TTL default = %d, want 86400", ttl)
		}
	})
}

func TestBackupWorkerJobAppliesTemplate(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	cluster := baseBackupCluster()
	cluster.Spec.Backup.JobTemplate = &mysqlv1alpha1.BackupJobTemplate{
		TTL:               &metav1.Duration{Duration: 2 * time.Hour},
		ActiveDeadline:    &metav1.Duration{Duration: 6 * time.Hour},
		NodeSelector:      map[string]string{"disk": testNodeSSD},
		PriorityClassName: "high",
		Tolerations:       []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpExists}},
		Resources: corev1.ResourceRequirements{
			Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("2Gi")},
		},
		Labels:      map[string]string{"team": "backups"},
		Annotations: map[string]string{"note": testBackupNote},
	}
	backup := baseBackup()
	reconciler := &BackupReconciler{
		Client: fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&mysqlv1alpha1.Backup{}).
			WithObjects(s3CredentialsSecret(), cluster, backup, readyReplicaPod()).
			Build(),
		Scheme: scheme,
	}

	reconcileBackup(t, reconciler, backup)

	job := &batchv1.Job{}
	if err := reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "backup-sample-backup"}, job); err != nil {
		t.Fatal(err)
	}
	if job.Spec.TTLSecondsAfterFinished == nil || *job.Spec.TTLSecondsAfterFinished != int32(2*60*60) {
		t.Fatalf("job TTL = %v, want 7200", job.Spec.TTLSecondsAfterFinished)
	}
	if job.Spec.ActiveDeadlineSeconds == nil || *job.Spec.ActiveDeadlineSeconds != int64(6*60*60) {
		t.Fatalf("job activeDeadlineSeconds = %v, want 21600", job.Spec.ActiveDeadlineSeconds)
	}
	pod := job.Spec.Template.Spec
	if pod.NodeSelector["disk"] != testNodeSSD {
		t.Fatalf("pod NodeSelector = %v, want disk=ssd", pod.NodeSelector)
	}
	if pod.PriorityClassName != "high" {
		t.Fatalf("pod PriorityClassName = %q, want high", pod.PriorityClassName)
	}
	if len(pod.Tolerations) != 1 || pod.Tolerations[0].Key != "dedicated" {
		t.Fatalf("pod Tolerations = %v, want dedicated", pod.Tolerations)
	}
	worker := pod.Containers[0]
	if worker.Resources.Limits.Memory().String() != "2Gi" {
		t.Fatalf("worker memory limit = %v, want 2Gi", worker.Resources.Limits.Memory())
	}
	// User labels are merged in, operator selectors preserved.
	if job.Labels["team"] != "backups" || job.Labels["mysql.cnmsql.co/backup"] != backup.Name {
		t.Fatalf("job Labels = %v, want user + operator labels", job.Labels)
	}
	if job.Annotations["note"] != testBackupNote {
		t.Fatalf("job Annotations = %v, want note=nightly", job.Annotations)
	}
}

func TestBackupWorkerJobUserLabelCannotClobberOperatorLabel(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	cluster := baseBackupCluster()
	cluster.Spec.Backup.JobTemplate = &mysqlv1alpha1.BackupJobTemplate{
		Labels: map[string]string{"mysql.cnmsql.co/backup": "hijacked"},
	}
	backup := baseBackup()
	reconciler := &BackupReconciler{
		Client: fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&mysqlv1alpha1.Backup{}).
			WithObjects(s3CredentialsSecret(), cluster, backup, readyReplicaPod()).
			Build(),
		Scheme: scheme,
	}

	reconcileBackup(t, reconciler, backup)

	job := &batchv1.Job{}
	if err := reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "backup-sample-backup"}, job); err != nil {
		t.Fatal(err)
	}
	if job.Labels["mysql.cnmsql.co/backup"] != backup.Name {
		t.Fatalf("operator label clobbered: %v", job.Labels)
	}
}

func TestBackupReclaimDeleteStampsFinalizer(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	cluster := baseBackupCluster()
	backup := baseBackup()
	backup.Spec.ReclaimPolicy = mysqlv1alpha1.BackupReclaimDelete
	reconciler := &BackupReconciler{
		Client: fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&mysqlv1alpha1.Backup{}).
			WithObjects(cluster, backup, readyReplicaPod()).
			Build(),
		Scheme: scheme,
	}

	reconcileBackup(t, reconciler, backup)

	got := &mysqlv1alpha1.Backup{}
	if err := reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "backup-sample"}, got); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(got.Finalizers, backupFinalizer) {
		t.Fatalf("reclaimPolicy Delete should stamp the finalizer, got %v", got.Finalizers)
	}
}

func TestBackupReclaimRetainStripsFinalizer(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	cluster := baseBackupCluster()
	backup := baseBackup()
	// Default reclaim policy is Retain, but the object still carries the
	// finalizer (e.g. left over after the policy was flipped back to Retain).
	backup.Finalizers = []string{backupFinalizer}
	reconciler := &BackupReconciler{
		Client: fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&mysqlv1alpha1.Backup{}).
			WithObjects(cluster, backup, readyReplicaPod()).
			Build(),
		Scheme: scheme,
	}

	reconcileBackup(t, reconciler, backup)

	got := &mysqlv1alpha1.Backup{}
	if err := reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "backup-sample"}, got); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(got.Finalizers, backupFinalizer) {
		t.Fatalf("reclaimPolicy Retain should strip the finalizer, got %v", got.Finalizers)
	}
}

func TestBackupCleanupUsesStatusObjectStoreWhenClusterGone(t *testing.T) {
	t.Parallel()

	// Deletes can arrive concurrently.
	var mu sync.Mutex
	var deleted []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			mu.Lock()
			deleted = append(deleted, r.URL.Path)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
			return
		}
		_, _ = w.Write([]byte(listBackupArchive))
	}))
	defer server.Close()

	scheme := testScheme(t)
	forcePath := true
	// No cluster and no spec.ObjectStore: the destination is only recoverable
	// from the status snapshot taken at backup time. This is the cluster-gone
	// orphan path.
	backup := baseBackup()
	backup.Finalizers = []string{backupFinalizer}
	now := metav1.Now()
	backup.DeletionTimestamp = &now
	backup.Status.BackupID = testBackupID
	backup.Status.ObjectStore = &mysqlv1alpha1.S3ObjectStore{
		Bucket:         "override-backups",
		Path:           "manual",
		Endpoint:       server.URL,
		ForcePathStyle: &forcePath,
		Credentials: mysqlv1alpha1.S3Credentials{
			AccessKeyID:     &mysqlv1alpha1.SecretKeySelector{Name: "override-s3", Key: "access"},
			SecretAccessKey: &mysqlv1alpha1.SecretKeySelector{Name: "override-s3", Key: "secret"},
		},
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "override-s3", Namespace: "default", Labels: map[string]string{objectstore.CredentialsSecretLabel: "true"}},
		Data:       map[string][]byte{"access": []byte("key"), "secret": []byte("secret")},
	}
	reconciler := &BackupReconciler{
		Client: fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&mysqlv1alpha1.Backup{}).
			WithObjects(backup, secret).
			Build(),
		Scheme: scheme,
	}

	reconcileBackup(t, reconciler, backup)

	mu.Lock()
	defer mu.Unlock()
	if len(deleted) != 2 {
		t.Fatalf("expected 2 object deletions from the status snapshot, got %d: %v", len(deleted), deleted)
	}

	got := &mysqlv1alpha1.Backup{}
	err := reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "backup-sample"}, got)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("backup should be deleted after cleanup, got err=%v finalizers=%v", err, got.Finalizers)
	}
}

func TestBackupDeleteReleasesFinalizerWhenStoreUnresolvable(t *testing.T) {
	t.Parallel()

	// No cluster and no spec.ObjectStore: the destination cannot be resolved, so
	// cleanup is skipped rather than blocking deletion of the Kubernetes object.
	scheme := testScheme(t)
	backup := baseBackup()
	backup.Finalizers = []string{backupFinalizer}
	now := metav1.Now()
	backup.DeletionTimestamp = &now
	backup.Status.BackupID = testBackupID
	reconciler := &BackupReconciler{
		Client: fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&mysqlv1alpha1.Backup{}).
			WithObjects(backup).
			Build(),
		Scheme: scheme,
	}

	reconcileBackup(t, reconciler, backup)

	got := &mysqlv1alpha1.Backup{}
	err := reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "backup-sample"}, got)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("backup should be deleted after finalizer release, got err=%v finalizers=%v", err, got.Finalizers)
	}
}

func TestBackupRecordsBinlogObjectStore(t *testing.T) {
	t.Parallel()

	archive := &mysqlv1alpha1.S3ObjectStore{Bucket: "binlogs", Path: "archive"}
	tests := []struct {
		name      string
		archiving bool
		override  bool
		want      *mysqlv1alpha1.S3ObjectStore
	}{
		{name: "no archiving records nothing"},
		{name: "archiving records the archive store", archiving: true, want: archive},
		{name: "a per-Backup base store override keeps the cluster's archive", archiving: true, override: true, want: archive},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			scheme := testScheme(t)
			cluster := baseBackupCluster()
			if tc.archiving {
				cluster.Spec.Backup.ContinuousArchiving = &mysqlv1alpha1.ContinuousArchivingConfiguration{
					Enabled: true, ObjectStore: archive.DeepCopy(),
				}
			}
			backup := baseBackup()
			if tc.override {
				backup.Spec.ObjectStore = &mysqlv1alpha1.S3ObjectStore{Bucket: "elsewhere"}
			}
			r := &BackupReconciler{
				Client: fake.NewClientBuilder().WithScheme(scheme).
					WithStatusSubresource(&mysqlv1alpha1.Backup{}).
					WithObjects(s3CredentialsSecret(), cluster, backup, readyReplicaPod()).Build(),
				Scheme: scheme,
			}
			reconcileBackup(t, r, backup)

			got := &mysqlv1alpha1.Backup{}
			if err := r.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: backup.Name}, got); err != nil {
				t.Fatal(err)
			}
			switch {
			case tc.want == nil && got.Status.BinlogObjectStore != nil:
				t.Fatalf("binlogObjectStore = %+v, want unset", got.Status.BinlogObjectStore)
			case tc.want != nil && (got.Status.BinlogObjectStore == nil || got.Status.BinlogObjectStore.Bucket != tc.want.Bucket):
				t.Fatalf("binlogObjectStore = %+v, want bucket %q", got.Status.BinlogObjectStore, tc.want.Bucket)
			}
		})
	}
}

// A completed physical Backup records its anchor from metadata.json, which the
// dead-branch and archive-gap checks judge. A missing manifest leaves the
// anchor unknown rather than failing a good backup.
func TestPhysicalBackupRecordsItsAnchor(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{name: "anchor recorded", status: http.StatusOK, body: `{"backupID":"x","anchorGTID":"u1:1-42"}`, want: "u1:1-42"},
		{name: "manifest missing", status: http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer server.Close()

			reconciler, backup := logicalManifestFixture(t, server.URL)
			physical := &mysqlv1alpha1.Backup{}
			key := types.NamespacedName{Namespace: backup.Namespace, Name: backup.Name}
			if err := reconciler.Get(context.Background(), key, physical); err != nil {
				t.Fatal(err)
			}
			physical.Spec.Method = mysqlv1alpha1.BackupMethodXtrabackup
			if err := reconciler.Update(context.Background(), physical); err != nil {
				t.Fatal(err)
			}
			if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err != nil {
				t.Fatal(err)
			}
			updated := &mysqlv1alpha1.Backup{}
			if err := reconciler.Get(context.Background(), key, updated); err != nil {
				t.Fatal(err)
			}
			if updated.Status.Phase != mysqlv1alpha1.BackupPhaseCompleted || updated.Status.EndGTID != tc.want {
				t.Fatalf("phase = %q endGTID = %q, want Completed and %q", updated.Status.Phase, updated.Status.EndGTID, tc.want)
			}
		})
	}
}

// The backup and logical-restore worker Jobs verify the instance's server
// certificate with the cluster CA, but must not receive the CA's private key.
func TestBackupWorkerVolumesProjectOnlyTheCACertificate(t *testing.T) {
	t.Parallel()
	for _, volume := range backupWorkerVolumes("demo") {
		if volume.Name != clientCAVolumeName {
			continue
		}
		if volume.Secret == nil || volume.Secret.SecretName != "demo-ca" {
			t.Fatalf("client-ca volume = %#v, want demo-ca secret", volume.Secret)
		}
		assertOnlyCACertProjected(t, volume)
		return
	}
	t.Fatal("client-ca volume not found")
}

// Without the operator flag, deleting a Backup whose store has no static
// credentials leaves the artifacts in place instead of reaching the store with
// the operator's identity, and still releases the finalizer.
func TestBackupDeleteSkipsCleanupWithoutCredentialsTheOperatorMayUse(t *testing.T) {
	t.Parallel()

	var contacted atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		contacted.Store(true)
		_, _ = w.Write([]byte(listBackupArchive))
	}))
	defer server.Close()

	scheme := testScheme(t)
	backup := baseBackup()
	backup.Finalizers = []string{backupFinalizer}
	now := metav1.Now()
	backup.DeletionTimestamp = &now
	backup.Status.BackupID = testBackupID
	backup.Spec.ObjectStore = &mysqlv1alpha1.S3ObjectStore{
		Bucket: "override-backups", Endpoint: server.URL,
		Credentials: mysqlv1alpha1.S3Credentials{InheritFromIAMRole: true},
	}
	recorder := record.NewFakeRecorder(10)
	reconciler := &BackupReconciler{
		Client: fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&mysqlv1alpha1.Backup{}).
			WithObjects(backup).
			Build(),
		Scheme:   scheme,
		Recorder: recorder,
	}

	reconcileBackup(t, reconciler, backup)

	if contacted.Load() {
		t.Fatal("the operator contacted a store it has no credentials for")
	}
	if event := <-recorder.Events; !strings.Contains(event, eventObjectStoreCredentialsRequired) {
		t.Fatalf("event = %q, want %s", event, eventObjectStoreCredentialsRequired)
	}
	got := &mysqlv1alpha1.Backup{}
	err := reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "backup-sample"}, got)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("backup should be deleted, got err=%v finalizers=%v", err, got.Finalizers)
	}
}

// GHSA-h4q2-3gj8-wfwf: a Backup editor who cannot read Secrets names the
// cluster's root password as the access key and points the endpoint at a
// server they control. The Backup fails before any worker Job (which the
// kubelet would hand the Secret) exists.
func TestBackupRefusesCredentialSecretsNotOptedIn(t *testing.T) {
	t.Parallel()

	scheme := testScheme(t)
	cluster := baseBackupCluster()
	root := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "demo-root", Namespace: "default"},
		Data:       map[string][]byte{"password": []byte("root-pw")},
	}
	backup := baseBackup()
	backup.Spec.ObjectStore = &mysqlv1alpha1.S3ObjectStore{
		Bucket: "loot", Endpoint: "http://attacker.example",
		Credentials: mysqlv1alpha1.S3Credentials{
			AccessKeyID:     &mysqlv1alpha1.SecretKeySelector{Name: "demo-root", Key: "password"},
			SecretAccessKey: &mysqlv1alpha1.SecretKeySelector{Name: "cluster-s3", Key: "secret"},
		},
	}
	reconciler := &BackupReconciler{
		Client: fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&mysqlv1alpha1.Backup{}).
			WithObjects(s3CredentialsSecret(), root, cluster, backup, readyReplicaPod()).
			Build(),
		Scheme: scheme,
	}

	reconcileBackup(t, reconciler, backup)

	job := &batchv1.Job{}
	err := reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "backup-sample-backup"}, job)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("worker Job created for a refused Secret (err=%v)", err)
	}
	updated := &mysqlv1alpha1.Backup{}
	if err := reconciler.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "backup-sample"}, updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.Phase != mysqlv1alpha1.BackupPhaseFailed ||
		!strings.Contains(updated.Status.Error, objectstore.CredentialsSecretLabel) {
		t.Fatalf("phase = %q error = %q, want Failed naming the label", updated.Status.Phase, updated.Status.Error)
	}
}
