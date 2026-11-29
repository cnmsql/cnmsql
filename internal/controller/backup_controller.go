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
	"errors"
	"fmt"
	"maps"
	"sort"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	snapshotv1 "github.com/kubernetes-csi/external-snapshotter/client/v8/apis/volumesnapshot/v1"
	"sigs.k8s.io/controller-runtime/pkg/handler"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/internal/controller/topology"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/objectstore"
)

const (
	backupPhasePending   = string(mysqlv1alpha1.BackupPhasePending)
	backupPhaseRunning   = string(mysqlv1alpha1.BackupPhaseRunning)
	backupPhaseCompleted = string(mysqlv1alpha1.BackupPhaseCompleted)
	backupPhaseFailed    = string(mysqlv1alpha1.BackupPhaseFailed)
)

// backupFinalizer triggers object-store cleanup of a Backup's archive when the
// Backup object is deleted, so removing the Kubernetes object also reclaims the
// remote backup.xbstream and metadata.json.
//
// It is opt-in: the operator only adds it when the Backup's reclaim policy is
// Delete, because removing the only copy of a recovery point by default is
// dangerous (accidental deletes, namespace teardown, owner-ref cascades, GitOps
// prunes). A user opts in with spec.reclaimPolicy: Delete on the Backup, or via
// a ScheduledBackup's spec.reclaimPolicy, which the generated Backups inherit.
const backupFinalizer = mysqlv1alpha1.BackupCleanupFinalizer

// BackupReconciler reconciles one-shot physical Backup objects.
type BackupReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder
	// OperatorImageName is the image the operator controller runs as. It is
	// used for the backup worker's bootstrap init container, which copies the
	// manager binary into a shared volume (the instance image no longer ships
	// it). Falls back to the instance image when empty.
	OperatorImageName string
	// ObjectStoreAmbientCredentials lets the operator sign object-store requests
	// with its own cloud identity for a store that has no static credentials. Off
	// by default: that identity is shared by every tenant (GHSA-qxwf-59cm-cj4x).
	ObjectStoreAmbientCredentials bool
	// SnapshotClient drives a source instance's volume-snapshot hold. Nil uses
	// the mTLS control API.
	SnapshotClient SnapshotControlClient
	// APIReader reads the cluster-scoped objects a snapshot preflight checks
	// (the PersistentVolume, VolumeSnapshotClasses) without the cache: a cached
	// read would start a cluster-wide informer for one lookup, and in a
	// namespaced install, which may not list them, would block on it. Nil
	// reads through the client.
	APIReader client.Reader
}

// +kubebuilder:rbac:groups=mysql.cnmsql.co,resources=backups,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=mysql.cnmsql.co,resources=backups/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=mysql.cnmsql.co,resources=backups/finalizers,verbs=update
// +kubebuilder:rbac:groups=mysql.cnmsql.co,resources=clusters,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods;secrets;persistentvolumeclaims,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=patch
// +kubebuilder:rbac:groups="",resources=persistentvolumes,verbs=get;list;watch
// +kubebuilder:rbac:groups=snapshot.storage.k8s.io,resources=volumesnapshots,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=snapshot.storage.k8s.io,resources=volumesnapshotclasses;volumesnapshotcontents,verbs=get;list;watch
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

// Reconcile creates and tracks the backup worker Job for a Backup.
func (r *BackupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	backup := &mysqlv1alpha1.Backup{}
	if err := r.Get(ctx, req.NamespacedName, backup); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	backup.SetDefaults()

	if !backup.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, backup)
	}

	// Keep the cleanup finalizer in sync with the reclaim policy before anything
	// else, so a backup that opts in (even after it completed) is protected and
	// one that opts back out drops the finalizer.
	if changed, err := r.reconcileFinalizer(ctx, backup); err != nil || changed {
		return ctrl.Result{}, err
	}

	if backupTerminal(backup.Status.Phase) {
		return ctrl.Result{}, r.dropTerminalSnapshotRelease(ctx, backup)
	}

	cluster := &mysqlv1alpha1.Cluster{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: backup.Namespace, Name: backup.Spec.Cluster.Name}, cluster); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, r.failBackup(ctx, backup, "ClusterNotFound", fmt.Sprintf("Cluster %q was not found", backup.Spec.Cluster.Name))
		}
		return ctrl.Result{}, err
	}
	cluster.SetDefaults()

	method := backup.Spec.Method
	// A volume snapshot needs no object store and runs no Job: it branches
	// before either is resolved.
	if method == mysqlv1alpha1.BackupMethodVolumeSnapshot {
		return r.reconcileVolumeSnapshot(ctx, backup, cluster)
	}
	buildKeys, reason, message := backupKeysForMethod(backup)
	if reason != "" {
		return ctrl.Result{}, r.failBackup(ctx, backup, reason, message)
	}

	store, err := backupObjectStore(backup, cluster)
	if err != nil {
		return ctrl.Result{}, r.failBackup(ctx, backup, "ObjectStoreNotConfigured", err.Error())
	}
	backupID := backup.Status.BackupID
	if backupID == "" {
		backupID = defaultBackupID(backup)
	}
	keys, err := buildKeys(*store, cluster.Name, backup.Name, backupID)
	if err != nil {
		return ctrl.Result{}, r.failBackup(ctx, backup, "InvalidObjectStore", err.Error())
	}
	// The worker Job gets the credential Secrets through the kubelet, so they
	// are checked here, before the Job exists.
	if err := objectstore.CheckStoreSecrets(ctx, r.Client, backup.Namespace, store); err != nil {
		if errors.Is(err, objectstore.ErrCredentialsSecretRefused) {
			return ctrl.Result{}, r.failBackup(ctx, backup, reasonObjectStoreCredentialsRefused, err.Error())
		}
		return ctrl.Result{}, err
	}

	// A logical backup runs as cnmsql_dump, which the Cluster reconciler creates
	// (or migrates onto an older cluster). Wait for it rather than fail, until
	// the worker Job exists.
	if method == mysqlv1alpha1.BackupMethodLogical && backup.Status.JobName == "" &&
		!apimeta.IsStatusConditionTrue(cluster.Status.Conditions, mysqlv1alpha1.ConditionDumpAccountReady) {
		return ctrl.Result{RequeueAfter: provisioningRequeue}, r.markBackupPending(ctx, backup, "DumpAccountNotReady",
			fmt.Sprintf("Waiting for the %s condition on Cluster %q", mysqlv1alpha1.ConditionDumpAccountReady, cluster.Name))
	}

	sourceInstance, err := r.selectBackupSource(ctx, backup, cluster)
	if err != nil {
		return ctrl.Result{}, r.failBackup(ctx, backup, "NoBackupSource", err.Error())
	}
	jobName := backupJobName(backup)
	image := backupWorkerImage(cluster)
	operatorImage := r.OperatorImageName
	if operatorImage == "" {
		operatorImage = image
	}
	jobTemplate := resolveBackupJobTemplate(backup, cluster)
	job := backupJob(backup, cluster, *store, keys, backupID, sourceInstance, image, operatorImage, jobName, jobTemplate)
	if err := controllerutil.SetControllerReference(backup, job, r.Scheme); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.createBackupJob(ctx, job); err != nil {
		return ctrl.Result{}, err
	}

	if err := r.patchBackupStatus(ctx, backup, func(status *mysqlv1alpha1.BackupStatus) {
		if status.StartedAt == nil {
			now := metav1.Now()
			status.StartedAt = &now
		}
		status.Phase = mysqlv1alpha1.BackupPhaseRunning
		status.Method = method
		status.BackupID = backupID
		status.JobName = jobName
		status.InstanceName = sourceInstance
		status.DestinationPath = keys.ArchiveURI
		status.ObjectStore = store
		status.BinlogObjectStore = anchoredBinlogObjectStore(cluster)
		status.Error = ""
		setBackupCondition(status, mysqlv1alpha1.ConditionProgressing, metav1.ConditionTrue, backupPhaseRunning, "Backup worker Job is running", backup.Generation)
		setBackupCondition(status, mysqlv1alpha1.ConditionReady, metav1.ConditionFalse, backupPhaseRunning, "Backup worker Job is running", backup.Generation)
	}); err != nil {
		return ctrl.Result{}, err
	}

	latestJob := &batchv1.Job{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: backup.Namespace, Name: jobName}, latestJob); err != nil {
		// The Job was just created, so it may not be visible yet (creation is
		// async and the client reads through a cache). Requeue instead of
		// failing the reconcile, which would flap the phase back to Error.
		if apierrors.IsNotFound(err) {
			return ctrl.Result{RequeueAfter: provisioningRequeue}, nil
		}
		return ctrl.Result{}, err
	}
	switch {
	case latestJob.Status.Succeeded > 0:
		return ctrl.Result{}, r.completeBackup(ctx, backup, method, store, keys, jobName)
	case jobFinished(latestJob, batchv1.JobFailed):
		// Not gated on Status.Failed: a Job killed at its active deadline can be
		// marked Failed before any pod is counted as failed.
		reason, message := jobFailure(latestJob)
		// The worker states a precise reason (LogicalToolUnavailable, ...) in
		// its termination message when it knows one.
		if workerReason, workerMessage, ok := r.workerFailure(ctx, latestJob); ok {
			reason, message = workerReason, workerMessage
		}
		return ctrl.Result{}, r.failBackup(ctx, backup, reason, message)
	default:
		return ctrl.Result{RequeueAfter: provisioningRequeue}, nil
	}
}

// completeBackup records a Backup whose worker Job succeeded. A logical
// backup's results live in its manifest, and a physical backup's anchor in its
// metadata; both are read before declaring the Backup complete, so a completed
// Backup always shows what it holds.
func (r *BackupReconciler) completeBackup(
	ctx context.Context, backup *mysqlv1alpha1.Backup, method mysqlv1alpha1.BackupMethod,
	store *mysqlv1alpha1.S3ObjectStore, keys objectstore.BackupKeys, jobName string,
) error {
	var manifest *objectstore.LogicalBackupMetadata
	if method == mysqlv1alpha1.BackupMethodLogical {
		var err error
		manifest, err = r.readLogicalManifest(ctx, backup.Namespace, store, keys)
		if errors.Is(err, objectstore.ErrAmbientCredentialsDisabled) {
			// The worker uploaded the dump under the cluster's identity; only
			// the operator cannot read it back. Complete without the manifest's
			// details rather than failing a good backup.
			r.recordManifestUnreadable(backup, err)
			manifest, err = nil, nil
		}
		if err != nil {
			// A missing or undecodable manifest will not fix itself, so fail
			// the Backup instead of leaving it Running forever. Anything else
			// (store unreachable, credentials briefly unreadable) is retried.
			if !manifestUnrecoverable(err) {
				return fmt.Errorf("reading logical backup manifest: %w", err)
			}
			return r.failBackup(ctx, backup, "ManifestMissing",
				fmt.Sprintf("The worker Job reported success but its logical.json manifest could not be read from the object store: %v", err))
		}
	}
	anchor, err := r.physicalAnchor(ctx, method, backup.Namespace, store, keys)
	if err != nil {
		return err
	}
	logf.FromContext(ctx).Info("Backup completed", "backup", backup.Name, "job", jobName)
	return r.patchBackupStatus(ctx, backup, func(status *mysqlv1alpha1.BackupStatus) {
		now := metav1.Now()
		status.Phase = mysqlv1alpha1.BackupPhaseCompleted
		status.StoppedAt = &now
		status.Error = ""
		if manifest != nil {
			applyLogicalManifest(status, manifest)
		}
		if anchor != "" {
			status.EndGTID = anchor
		}
		setBackupCondition(status, mysqlv1alpha1.ConditionProgressing, metav1.ConditionFalse, backupPhaseCompleted, "Backup completed", backup.Generation)
		setBackupCondition(status, mysqlv1alpha1.ConditionReady, metav1.ConditionTrue, backupPhaseCompleted, "Backup completed", backup.Generation)
	})
}

// SetupWithManager sets up the controller with the Manager.
func (r *BackupReconciler) SetupWithManager(mgr ctrl.Manager) error {
	builder := ctrl.NewControllerManagedBy(mgr).
		For(&mysqlv1alpha1.Backup{}).
		Owns(&batchv1.Job{})
	// Watching VolumeSnapshots needs their CRD: without it the informer never
	// syncs. The snapshot step machine also requeues on its own, so a
	// snapshotter installed after startup still works, only slower.
	if volumeSnapshotAPIAvailable(mgr.GetRESTMapper()) {
		builder = builder.Watches(&snapshotv1.VolumeSnapshot{}, handler.EnqueueRequestsFromMapFunc(snapshotsForBackup))
	} else {
		mgr.GetLogger().Info("VolumeSnapshot CRD not installed; volumeSnapshot Backups are polled, not watched")
	}
	return builder.Complete(r)
}

// backupTerminal reports whether a Backup in phase is done. Failed is terminal
// like Completed: reconciling a failed Backup again would mark it Running
// before re-reading its failed Job, and each of those status patches triggers
// the next reconcile. A failed Backup is retried by recreating it.
func backupTerminal(phase mysqlv1alpha1.BackupPhase) bool {
	return phase == mysqlv1alpha1.BackupPhaseCompleted || phase == mysqlv1alpha1.BackupPhaseFailed
}

func backupObjectStore(backup *mysqlv1alpha1.Backup, cluster *mysqlv1alpha1.Cluster) (*mysqlv1alpha1.S3ObjectStore, error) {
	if backup.Spec.ObjectStore != nil {
		return backup.Spec.ObjectStore, nil
	}
	if cluster.Spec.Backup != nil && cluster.Spec.Backup.ObjectStore != nil {
		return cluster.Spec.Backup.ObjectStore, nil
	}
	return nil, fmt.Errorf("backup requires spec.objectStore or cluster spec.backup.objectStore")
}

func defaultBackupID(backup *mysqlv1alpha1.Backup) string {
	if backup.UID != "" {
		return backup.Name + "-" + string(backup.UID)
	}
	return fmt.Sprintf("%s-%d", backup.Name, backup.CreationTimestamp.Unix())
}

func backupJobName(backup *mysqlv1alpha1.Backup) string {
	return backup.Name + "-backup"
}

// defaultBackupJobTTL is how long a finished backup worker Job is kept when
// neither the Backup nor the cluster overrides it.
const defaultBackupJobTTL = 24 * time.Hour

// resolveBackupJobTemplate merges the per-Backup and cluster-wide job templates
// field by field: the Backup's spec.jobTemplate wins per field, then the
// cluster-wide spec.backup.jobTemplate. Labels and annotations are merged across
// both levels (the Backup's keys win on conflict). It always returns a usable
// template; the caller applies the built-in TTL default separately.
func resolveBackupJobTemplate(backup *mysqlv1alpha1.Backup, cluster *mysqlv1alpha1.Cluster) mysqlv1alpha1.BackupJobTemplate {
	// Highest priority first: the Backup's own template, then the cluster default.
	levels := []*mysqlv1alpha1.BackupJobTemplate{backup.Spec.JobTemplate}
	if cluster.Spec.Backup != nil {
		levels = append(levels, cluster.Spec.Backup.JobTemplate)
	}
	return mergeJobTemplates(levels...)
}

// mergeJobTemplates merges worker Job templates field by field, highest
// priority first: the first level that sets a field wins. Labels and
// annotations are merged across every level, earlier levels winning on
// conflict.
func mergeJobTemplates(levels ...*mysqlv1alpha1.BackupJobTemplate) mysqlv1alpha1.BackupJobTemplate {
	var out mysqlv1alpha1.BackupJobTemplate
	for _, t := range levels {
		if t == nil {
			continue
		}
		if out.TTL == nil && t.TTL != nil {
			out.TTL = t.TTL
		}
		if out.ActiveDeadline == nil && t.ActiveDeadline != nil {
			out.ActiveDeadline = t.ActiveDeadline
		}
		if !hasResourceRequirements(out.Resources) && hasResourceRequirements(t.Resources) {
			out.Resources = t.Resources
		}
		if out.NodeSelector == nil && t.NodeSelector != nil {
			out.NodeSelector = t.NodeSelector
		}
		if out.Tolerations == nil && t.Tolerations != nil {
			out.Tolerations = t.Tolerations
		}
		if out.Affinity == nil && t.Affinity != nil {
			out.Affinity = t.Affinity
		}
		if out.PriorityClassName == "" && t.PriorityClassName != "" {
			out.PriorityClassName = t.PriorityClassName
		}
		// Overlay the already-resolved (higher-priority) keys on top of this
		// level's keys so the earlier level's values win on conflict while
		// lower-level keys are still carried through.
		out.Labels = combineStringMaps(t.Labels, out.Labels)
		out.Annotations = combineStringMaps(t.Annotations, out.Annotations)
	}
	return out
}

func hasResourceRequirements(r corev1.ResourceRequirements) bool {
	return len(r.Requests) > 0 || len(r.Limits) > 0 || len(r.Claims) > 0
}

// combineStringMaps returns a new map with base's entries overlaid by overlay's
// (overlay wins on conflict), mutating neither input. It returns nil when both
// are empty.
func combineStringMaps(base, overlay map[string]string) map[string]string {
	if len(base) == 0 && len(overlay) == 0 {
		return nil
	}
	out := make(map[string]string, len(base)+len(overlay))
	maps.Copy(out, base)
	maps.Copy(out, overlay)
	return out
}

// backupJobTTLSeconds resolves the finished-Job retention
// (ttlSecondsAfterFinished) in seconds from the resolved template, falling back
// to the 24h default. A negative duration is invalid and falls back to the
// default; a zero duration is honoured (delete immediately).
func backupJobTTLSeconds(tpl mysqlv1alpha1.BackupJobTemplate) int32 {
	if d := tpl.TTL; d != nil && d.Duration >= 0 {
		return int32(d.Seconds())
	}
	return int32(defaultBackupJobTTL.Seconds())
}

// defaultBackupJobActiveDeadline bounds a backup worker Job's runtime when
// neither the Backup nor the cluster overrides it. It is generous on purpose: it
// exists to fail a stalled worker, not to race a large but healthy backup.
const defaultBackupJobActiveDeadline = 24 * time.Hour

// backupJobActiveDeadlineSeconds resolves the worker Job's activeDeadlineSeconds
// from the resolved template, falling back to the 24h default. A negative
// duration is invalid and falls back to the default; a zero duration disables
// the deadline (nil), since Kubernetes rejects activeDeadlineSeconds of 0.
func backupJobActiveDeadlineSeconds(tpl mysqlv1alpha1.BackupJobTemplate) *int64 {
	d := defaultBackupJobActiveDeadline
	if tpl.ActiveDeadline != nil && tpl.ActiveDeadline.Duration >= 0 {
		d = tpl.ActiveDeadline.Duration
	}
	seconds := int64(d.Seconds())
	if seconds <= 0 {
		return nil
	}
	return &seconds
}

func backupWorkerImage(cluster *mysqlv1alpha1.Cluster) string {
	switch {
	case cluster.Status.Image != "":
		return cluster.Status.Image
	case cluster.Spec.ImageName != "":
		return cluster.Spec.ImageName
	default:
		return defaultInstanceImage
	}
}

func (r *BackupReconciler) selectBackupSource(ctx context.Context, backup *mysqlv1alpha1.Backup, cluster *mysqlv1alpha1.Cluster) (string, error) {
	target := backup.Spec.Target
	if target == "" && cluster.Spec.Backup != nil {
		target = cluster.Spec.Backup.Target
	}
	if target == "" {
		target = mysqlv1alpha1.BackupTargetPreferStandby
	}
	if target == mysqlv1alpha1.BackupTargetPrimary {
		if cluster.Status.CurrentPrimary == "" {
			return "", fmt.Errorf("cluster currentPrimary is not set")
		}
		return cluster.Status.CurrentPrimary, nil
	}

	var pods corev1.PodList
	if err := r.List(ctx, &pods,
		client.InNamespace(cluster.Namespace),
		client.MatchingLabels{clusterLabel: cluster.Name},
	); err != nil {
		return "", err
	}
	var replicas []string
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Labels[roleLabel] != roleReplica || !podReady(pod) {
			continue
		}
		replicas = append(replicas, pod.Name)
	}
	sort.Strings(replicas)
	if len(replicas) > 0 {
		return replicas[0], nil
	}
	if cluster.Status.CurrentPrimary == "" {
		return "", fmt.Errorf("no healthy replica and cluster currentPrimary is not set")
	}
	return cluster.Status.CurrentPrimary, nil
}

func backupJob(
	backup *mysqlv1alpha1.Backup,
	cluster *mysqlv1alpha1.Cluster,
	store mysqlv1alpha1.S3ObjectStore,
	keys objectstore.BackupKeys,
	backupID string,
	sourceInstance string,
	image string,
	operatorImage string,
	jobName string,
	tpl mysqlv1alpha1.BackupJobTemplate,
) *batchv1.Job {
	backoffLimit := int32(1)
	ttl := backupJobTTLSeconds(tpl)
	sourceHost := sourceInstance + "." + backup.Namespace + ".svc"
	env := backupObjectStoreEnv(store)
	streamPath := "/cluster/backup"
	if backup.Spec.Method == mysqlv1alpha1.BackupMethodLogical {
		streamPath = "/cluster/dump"
	}
	args := []string{
		managerInstanceCmd, "backup", "upload",
		"--source-manager-url=https://" + sourceHost + ":8080" + streamPath,
		"--source-manager-server-name=" + sourceHost,
		"--bucket=" + store.Bucket,
		"--archive-key=" + keys.ArchiveKey,
		"--metadata-key=" + keys.MetadataKey,
		"--backup-id=" + backupID,
		"--backup-name=" + backup.Name,
		"--cluster-name=" + cluster.Name,
		"--cluster-uid=" + string(cluster.UID),
		"--instance-name=" + sourceInstance,
		"--sha256",
		"--tls-cert=" + topology.ServerTLSPath + "/tls.crt",
		"--tls-key=" + topology.ServerTLSPath + "/tls.key",
		"--tls-ca=" + topology.ClientCAPath + "/ca.crt",
	}
	if backup.Spec.Method == mysqlv1alpha1.BackupMethodLogical {
		args = append(args, logicalWorkerArgs(backup, cluster)...)
	}
	// The data volume size bounds the stream, so it sizes the multipart parts:
	// the worker's default part size caps an upload at ~625GiB.
	if size := dataVolumeBytes(cluster); size > 0 {
		args = append(args, fmt.Sprintf("--expected-size-bytes=%d", size))
	}

	// Operator-owned labels take precedence over the template's, so a user can
	// add labels but not clobber the ones the operator selects on.
	jobLabels := combineStringMaps(tpl.Labels, workerJobLabels(cluster.Name, "mysql.cnmsql.co/backup", backup.Name))
	jobAnnotations := combineStringMaps(tpl.Annotations, nil)
	podLabels := combineStringMaps(tpl.Labels, map[string]string{clusterLabel: cluster.Name})

	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:        jobName,
			Namespace:   backup.Namespace,
			Labels:      jobLabels,
			Annotations: jobAnnotations,
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoffLimit,
			ActiveDeadlineSeconds:   backupJobActiveDeadlineSeconds(tpl),
			TTLSecondsAfterFinished: &ttl,
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      podLabels,
					Annotations: jobAnnotations,
				},
				Spec: corev1.PodSpec{
					RestartPolicy:     corev1.RestartPolicyNever,
					NodeSelector:      tpl.NodeSelector,
					Tolerations:       tpl.Tolerations,
					Affinity:          tpl.Affinity,
					PriorityClassName: tpl.PriorityClassName,
					InitContainers:    []corev1.Container{workerBootstrapContainer(operatorImage)},
					Containers: []corev1.Container{{
						Name:         backupWorkerContainer,
						Image:        image,
						Command:      []string{managerBinary},
						Args:         args,
						Env:          env,
						VolumeMounts: backupWorkerVolumeMounts(),
						Resources:    tpl.Resources,
					}},
					Volumes: backupWorkerVolumes(cluster.Name),
				},
			},
		},
	}
}

// workerJobLabels are the operator's labels on a worker Job: the app labels,
// the cluster, and ownerKey naming the object the Job works for. They take
// precedence over a job template's labels, so a user can add labels but not
// clobber the ones the operator selects on.
func workerJobLabels(clusterName, ownerKey, ownerName string) map[string]string {
	return map[string]string{
		"app.kubernetes.io/name":       appLabelValue,
		"app.kubernetes.io/managed-by": appLabelValue,
		clusterLabel:                   clusterName,
		ownerKey:                       ownerName,
	}
}

// workerBootstrapContainer copies the manager binary out of the operator image
// into a worker's shared scratch volume; the instance image no longer ships
// it, so the worker runs /controller/manager.
func workerBootstrapContainer(operatorImage string) corev1.Container {
	return corev1.Container{
		Name:         "bootstrap-controller",
		Image:        operatorImage,
		Command:      []string{"/manager"},
		Args:         []string{managerBootstrapCmd, managerBinary},
		VolumeMounts: backupWorkerVolumeMounts(),
	}
}

func backupObjectStoreEnv(store mysqlv1alpha1.S3ObjectStore) []corev1.EnvVar {
	env := []corev1.EnvVar{
		{Name: objectstore.EnvEndpoint, Value: store.Endpoint},
		{Name: objectstore.EnvRegion, Value: store.Region},
		{Name: objectstore.EnvSignatureVersion, Value: string(store.SignatureVersion)},
	}
	if store.ForcePathStyle != nil {
		env = append(env, corev1.EnvVar{
			Name: objectstore.EnvForcePathStyle, Value: fmt.Sprintf("%t", *store.ForcePathStyle),
		})
	}
	if store.Credentials.AccessKeyID != nil {
		env = append(env, secretKeyEnv(objectstore.EnvAccessKeyID, *store.Credentials.AccessKeyID))
	}
	if store.Credentials.SecretAccessKey != nil {
		env = append(env, secretKeyEnv(objectstore.EnvSecretAccessKey, *store.Credentials.SecretAccessKey))
	}
	if store.Credentials.SessionToken != nil {
		env = append(env, secretKeyEnv(objectstore.EnvSessionToken, *store.Credentials.SessionToken))
	}
	if store.ServerSideEncryption != nil {
		env = append(env, corev1.EnvVar{
			Name: objectstore.EnvServerSideEncryption, Value: *store.ServerSideEncryption,
		})
	}
	if store.StorageClass != nil {
		env = append(env, corev1.EnvVar{Name: objectstore.EnvStorageClass, Value: *store.StorageClass})
	}
	if store.TLS != nil {
		env = append(env, corev1.EnvVar{
			Name: objectstore.EnvTLSInsecure, Value: fmt.Sprintf("%t", store.TLS.InsecureSkipVerify),
		})
		if store.TLS.CABundleSecret != nil {
			env = append(env, secretKeyEnv(objectstore.EnvCABundle, *store.TLS.CABundleSecret))
		}
	}
	return env
}

// anchoredBinlogObjectStore is the archive store a backup taken now is anchored
// to: the cluster's, which a per-Backup spec.objectStore override does not
// move. Nil when the cluster does not archive.
func anchoredBinlogObjectStore(cluster *mysqlv1alpha1.Cluster) *mysqlv1alpha1.S3ObjectStore {
	if !cluster.IsArchivingEnabled() {
		return nil
	}
	return cluster.BinlogObjectStore().DeepCopy()
}

// objectStoreLocationEnv is backupObjectStoreEnv plus the bucket and path, for
// consumers that build object keys themselves (the archiver, restore).
func objectStoreLocationEnv(store mysqlv1alpha1.S3ObjectStore) []corev1.EnvVar {
	return append(backupObjectStoreEnv(store),
		corev1.EnvVar{Name: objectstore.EnvBucket, Value: store.Bucket},
		corev1.EnvVar{Name: objectstore.EnvPath, Value: store.Path},
	)
}

// binlogObjectStoreEnv renders store under the cnmsql_BINLOG_S3_* names, the
// second object store a restore Job reads when the binary-log archive is not
// kept with the base backups.
func binlogObjectStoreEnv(store mysqlv1alpha1.S3ObjectStore) []corev1.EnvVar {
	env := objectStoreLocationEnv(store)
	for i := range env {
		env[i].Name = objectstore.BinlogEnvName(env[i].Name)
	}
	return env
}

// recoveryStoreEnv renders a restore Job's object-store environment: the base
// backup's store, plus the binary-log archive's store when the restore replays
// binlogs and the archive is a different location. A restore without replay
// never reads the archive, so it does not depend on that store's Secrets. A
// single store renders exactly what it rendered before archive stores could be
// separated.
func recoveryStoreEnv(base, binlogs mysqlv1alpha1.S3ObjectStore, replay bool) []corev1.EnvVar {
	env := objectStoreLocationEnv(base)
	if replay && !base.SameLocation(&binlogs) {
		env = append(env, binlogObjectStoreEnv(binlogs)...)
	}
	return env
}

func secretKeyEnv(name string, selector mysqlv1alpha1.SecretKeySelector) corev1.EnvVar {
	return corev1.EnvVar{
		Name: name,
		ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
			LocalObjectReference: corev1.LocalObjectReference{Name: selector.Name},
			Key:                  selector.Key,
		}},
	}
}

func backupWorkerVolumes(clusterName string) []corev1.Volume {
	return []corev1.Volume{
		{Name: scratchVolumeName, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
		{Name: "client-tls", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: clusterName + "-client-tls"}}},
		caCertVolume(clientCAVolumeName, clusterName+"-ca"),
	}
}

func backupWorkerVolumeMounts() []corev1.VolumeMount {
	return []corev1.VolumeMount{
		{Name: scratchVolumeName, MountPath: scratchMountPath},
		{Name: "client-tls", MountPath: topology.ServerTLSPath, ReadOnly: true},
		{Name: clientCAVolumeName, MountPath: topology.ClientCAPath, ReadOnly: true},
	}
}

func (r *BackupReconciler) createBackupJob(ctx context.Context, job *batchv1.Job) error {
	current := &batchv1.Job{}
	err := r.Get(ctx, types.NamespacedName{Namespace: job.Namespace, Name: job.Name}, current)
	if apierrors.IsNotFound(err) {
		logf.FromContext(ctx).Info("Starting backup worker Job", "job", job.Name)
		return r.Create(ctx, job)
	}
	return err
}

// reconcileFinalizer adds or removes the cleanup finalizer so it matches the
// Backup's reclaim policy. It reports whether it changed the object (in which
// case the caller should stop this pass and let the update re-trigger reconcile).
func (r *BackupReconciler) reconcileFinalizer(ctx context.Context, backup *mysqlv1alpha1.Backup) (bool, error) {
	has := controllerutil.ContainsFinalizer(backup, backupFinalizer)
	// A Backup retention expired is being deleted with its artifacts, whatever
	// its reclaim policy.
	wants := backup.WantsObjectStoreCleanup() || backup.Annotations[mysqlv1alpha1.BackupDeleteVolumeSnapshotsAnnotation] == "true"
	switch {
	case wants && !has:
		controllerutil.AddFinalizer(backup, backupFinalizer)
		return true, r.Update(ctx, backup)
	case !wants && has:
		controllerutil.RemoveFinalizer(backup, backupFinalizer)
		return true, r.Update(ctx, backup)
	}
	return false, nil
}

// reconcileDelete cleans up the Backup's object-store artifacts and then
// releases the finalizer so the Kubernetes object can be removed. A cleanup
// failure requeues (via the returned error) so deletion never silently leaves
// half-cleaned remote state.
func (r *BackupReconciler) reconcileDelete(ctx context.Context, backup *mysqlv1alpha1.Backup) (ctrl.Result, error) {
	// A volumeSnapshot Backup deleted while it held its source releases it
	// first.
	if err := r.reconcileSnapshotRelease(ctx, backup); err != nil {
		return ctrl.Result{}, err
	}
	if !controllerutil.ContainsFinalizer(backup, backupFinalizer) {
		return ctrl.Result{}, nil
	}
	if backup.IsVolumeSnapshot() {
		if err := r.cleanupVolumeSnapshots(ctx, backup); err != nil {
			r.event(backup, corev1.EventTypeWarning, "CleanupFailed", err.Error())
			return ctrl.Result{}, err
		}
	}
	if err := r.cleanupObjectStore(ctx, backup); err != nil {
		if r.Recorder != nil {
			r.Recorder.Event(backup, corev1.EventTypeWarning, "CleanupFailed", err.Error())
		}
		return ctrl.Result{}, err
	}
	controllerutil.RemoveFinalizer(backup, backupFinalizer)
	return ctrl.Result{}, r.Update(ctx, backup)
}

// cleanupObjectStore removes the backup's archive directory (backup.xbstream +
// metadata.json) from the object store. It is a no-op when the backup never
// uploaded anything, and it skips (without blocking deletion) when the
// destination object store can no longer be resolved — e.g. the cluster that
// held the configuration is already gone and the Backup did not override it.
func (r *BackupReconciler) cleanupObjectStore(ctx context.Context, backup *mysqlv1alpha1.Backup) error {
	log := logf.FromContext(ctx)

	backupID := backup.Status.BackupID
	if backupID == "" {
		return nil
	}

	store, err := objectstore.BackupStore(ctx, r.Client, backup, nil)
	if err != nil {
		log.Info("Skipping backup object-store cleanup: object store not resolvable",
			"backup", backup.Name, "reason", err.Error())
		return nil
	}

	keys, err := objectstore.BuildBackupKeys(*store, backup.Spec.Cluster.Name, backup.Name, backupID)
	if err != nil {
		return err
	}
	cfg, err := objectstore.ResolveConfig(ctx, r.Client, backup.Namespace, store, r.ObjectStoreAmbientCredentials)
	if errors.Is(err, objectstore.ErrAmbientCredentialsDisabled) {
		// Holding the finalizer would not help: no retry gets the operator
		// credentials. Leave the artifacts and say so.
		log.Info("Skipping backup object-store cleanup: no credentials the operator may use",
			"backup", backup.Name, "reason", err.Error())
		if r.Recorder != nil {
			r.Recorder.Event(backup, corev1.EventTypeWarning, eventObjectStoreCredentialsRequired,
				fmt.Sprintf("Left the object-store artifacts under s3://%s in place: %v", store.Bucket, err))
		}
		return nil
	}
	if err != nil {
		return err
	}
	osClient, err := objectstore.NewClient(cfg)
	if err != nil {
		return err
	}

	// Delete the whole backup directory wholesale (archive + metadata), matching
	// the retention GC's per-backup removal.
	prefix := strings.TrimSuffix(keys.MetadataKey, objectstore.BackupMetadataName)
	if err := osClient.RemovePrefix(ctx, store.Bucket, prefix); err != nil {
		return err
	}
	log.Info("Removed backup object-store artifacts", "backup", backup.Name, "bucket", store.Bucket, "prefix", prefix)
	if r.Recorder != nil {
		r.Recorder.Event(backup, corev1.EventTypeNormal, "Cleanup",
			fmt.Sprintf("Removed object-store artifacts under s3://%s/%s", store.Bucket, prefix))
	}
	return nil
}

func (r *BackupReconciler) failBackup(ctx context.Context, backup *mysqlv1alpha1.Backup, reason, message string) error {
	return r.patchBackupStatus(ctx, backup, func(status *mysqlv1alpha1.BackupStatus) {
		now := metav1.Now()
		status.Phase = mysqlv1alpha1.BackupPhaseFailed
		status.StoppedAt = &now
		status.Error = message
		setBackupCondition(status, mysqlv1alpha1.ConditionProgressing, metav1.ConditionFalse, reason, message, backup.Generation)
		setBackupCondition(status, mysqlv1alpha1.ConditionReady, metav1.ConditionFalse, reason, message, backup.Generation)
		setBackupCondition(status, mysqlv1alpha1.ConditionDegraded, metav1.ConditionTrue, reason, message, backup.Generation)
	})
}

func (r *BackupReconciler) patchBackupStatus(
	ctx context.Context,
	backup *mysqlv1alpha1.Backup,
	mutate func(*mysqlv1alpha1.BackupStatus),
) error {
	latest := &mysqlv1alpha1.Backup{}
	key := types.NamespacedName{Namespace: backup.Namespace, Name: backup.Name}
	if err := r.Get(ctx, key, latest); err != nil {
		return err
	}
	before := latest.DeepCopy()
	mutate(&latest.Status)
	return r.Status().Patch(ctx, latest, client.MergeFrom(before))
}

func setBackupCondition(status *mysqlv1alpha1.BackupStatus, conditionType string, conditionStatus metav1.ConditionStatus, reason, message string, generation int64) {
	apimeta.SetStatusCondition(&status.Conditions, metav1.Condition{
		Type:               conditionType,
		Status:             conditionStatus,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: generation,
	})
}

// jobFailure returns the reason and message a failed worker Job reported on its
// Failed condition (e.g. DeadlineExceeded, BackoffLimitExceeded), so the Backup
// says why the worker gave up rather than only that it did.
func jobFailure(job *batchv1.Job) (string, string) {
	return workerJobFailure(job, "Backup worker")
}

// workerJobFailure is jobFailure for any worker Job, named worker in the
// message.
func workerJobFailure(job *batchv1.Job, worker string) (string, string) {
	for _, condition := range job.Status.Conditions {
		if condition.Type != batchv1.JobFailed || condition.Status != corev1.ConditionTrue {
			continue
		}
		if condition.Reason == "" {
			break
		}
		message := worker + " Job failed: " + condition.Reason
		if condition.Message != "" {
			message += ": " + condition.Message
		}
		return condition.Reason, message
	}
	return "JobFailed", worker + " Job failed"
}

func jobFinished(job *batchv1.Job, conditionType batchv1.JobConditionType) bool {
	for _, condition := range job.Status.Conditions {
		if condition.Type == conditionType && condition.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// dataVolumeBytes returns the size of the cluster's data volumes as the spec
// requests it, or zero when it cannot be resolved. A backup stream is roughly
// as large as the data on one volume, so this is what its upload is sized for.
func dataVolumeBytes(cluster *mysqlv1alpha1.Cluster) int64 {
	spec, err := pvcSpec(cluster.Spec.Storage)
	if err != nil {
		return 0
	}
	return spec.Resources.Requests.Storage().Value()
}
