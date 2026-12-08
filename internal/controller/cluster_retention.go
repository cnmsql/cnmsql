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
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/objectstore"
)

// retentionInterval throttles how often the operator runs a backup-retention GC
// pass against the object store. Listing/reading manifests is comparatively
// expensive, so it runs at most this often rather than every readyResync tick.
const retentionInterval = time.Hour

// eventRetentionNotOwned is the Warning event reason for a retention pass
// skipped because nothing at the store proves it is this cluster's.
const eventRetentionNotOwned = "RetentionNotOwned"

// reconcileRetention expires base backups (object-store and volume-snapshot
// ones, and the now-uncoverable binlog segments) and logical backups past
// spec.backup.retentionPolicy. It is best-effort and throttled: it only runs on
// an established cluster, at most once per retentionInterval, and a transient
// object-store error is returned for a retry without failing the wider
// reconcile.
func (r *ClusterReconciler) reconcileRetention(ctx context.Context, cluster *mysqlv1alpha1.Cluster) error {
	log := logf.FromContext(ctx)

	backup := cluster.Spec.Backup
	if backup == nil || backup.RetentionPolicy == "" || (backup.ObjectStore == nil && backup.VolumeSnapshot == nil) {
		return nil
	}
	// Only an established cluster owns its archive; a fresh/recovering one must
	// not prune.
	if cluster.Status.CurrentPrimary == "" {
		return nil
	}
	window, err := mysqlv1alpha1.ParseRetentionPolicy(backup.RetentionPolicy)
	if err != nil {
		// Validation already rejects this; guard anyway.
		return nil
	}
	if last := cluster.Status.LastRetentionRunTime; last != nil && time.Since(last.Time) < retentionInterval {
		return nil
	}

	// Volume-snapshot Backups are base backups too: they expire on the same
	// window and anchor the binlog horizon (design 045).
	snapshots, err := r.snapshotRetentionEntries(ctx, cluster)
	if err != nil {
		return err
	}
	cutoff := time.Now().Add(-window)
	if backup.ObjectStore == nil {
		// Snapshots alone: no archive to prune.
		plan := objectstore.PlanRetentionWithSnapshots(nil, snapshots, cutoff)
		if err := r.expireSnapshotBackups(ctx, cluster, plan.DeleteSnapshotBackups); err != nil {
			return err
		}
		if len(plan.DeleteSnapshotBackups) > 0 {
			log.Info("Applied backup retention", "deletedSnapshotBackups", len(plan.DeleteSnapshotBackups))
			r.Recorder.Event(cluster, corev1.EventTypeNormal, "BackupRetention", fmt.Sprintf(
				"Retention (%s) removed %d volume snapshot backup(s)", backup.RetentionPolicy, len(plan.DeleteSnapshotBackups)))
		}
		return r.stampRetentionRun(ctx, cluster)
	}
	return r.reconcileObjectStoreRetention(ctx, cluster, snapshots, cutoff)
}

// reconcileObjectStoreRetention is the pass over a cluster with an object
// store: base backups, the binlog archive and logical backups, planned
// together with the volume snapshots.
func (r *ClusterReconciler) reconcileObjectStoreRetention(
	ctx context.Context, cluster *mysqlv1alpha1.Cluster, snapshots []objectstore.SnapshotEntry, cutoff time.Time,
) error {
	log := logf.FromContext(ctx)
	backup := cluster.Spec.Backup
	store := backup.ObjectStore
	cfg, err := r.objectStoreConfig(ctx, cluster.Namespace, store)
	if reason := retentionCredentialsRefused(err); reason != "" {
		return r.skipRetention(ctx, cluster, reason, fmt.Sprintf("Skipped backup retention: %v", err))
	}
	if err != nil {
		return err
	}
	storeClient, err := objectstore.NewClient(cfg)
	if err != nil {
		return err
	}

	backups, err := objectstore.ListBaseBackups(ctx, storeClient, *store, cluster.Name)
	if err != nil {
		return err
	}
	// Logical backups expire on their own (below), but are listed up front:
	// their manifests help prove the store is this cluster's.
	logical, err := objectstore.ListLogicalBackups(ctx, storeClient, *store, cluster.Name)
	if err != nil {
		return err
	}
	// The archive may live in its own store; base and logical backups stay in
	// the backup store.
	binlogStore := cluster.BinlogObjectStore()
	binlogClient := storeClient
	if !store.SameLocation(binlogStore) {
		binlogClient, err = r.objectStoreClient(ctx, cluster.Namespace, binlogStore)
		if reason := retentionCredentialsRefused(err); reason != "" {
			return r.skipRetention(ctx, cluster, reason, fmt.Sprintf("Skipped backup retention: %v", err))
		}
		if err != nil {
			return err
		}
	}
	archived, index, err := listArchive(ctx, binlogClient, *binlogStore, cluster.Name)
	if err != nil {
		return err
	}
	binlogKeys := make([]objectstore.BinlogKeys, 0, len(archived))
	for _, file := range archived {
		binlogKeys = append(binlogKeys, file.Keys)
	}

	if reason := retentionOwnership(string(cluster.UID), store.SameLocation(binlogStore),
		backups, logical, len(binlogKeys), index); reason != "" {
		return r.skipRetention(ctx, cluster, eventRetentionNotOwned, "Skipped backup retention: "+reason)
	}

	if index == nil && len(binlogKeys) > 0 {
		// The archiver writes the index in the same pass as every file it ships, so
		// a non-empty archive with no index means the index was lost. PlanRetention
		// expires base backups but parks binlog GC until it comes back.
		log.Info("Archive index missing; retaining all archived binlogs this pass",
			"archivedBinlogs", len(binlogKeys))
	}

	mariadb := cluster.ResolvedFlavor() == mysqlv1alpha1.FlavorMariaDB
	plan, err := planRetention(ctx, binlogClient, *binlogStore, backups, snapshots, archived, index, cutoff, mariadb)
	if err != nil {
		return err
	}
	requestKey := objectstore.RetentionRequestKey(*binlogStore, cluster.Name)
	var previous objectstore.RetentionRequest
	if _, err := binlogClient.GetJSONIfExists(ctx, binlogStore.Bucket, requestKey, &previous); err != nil {
		return err
	}
	if err := plan.CarryRequest(ctx, previous, archived, index,
		objectstore.LookupBinlogManifests(binlogClient, binlogStore.Bucket)); err != nil {
		return err
	}

	// Base backups and binlogs anchor recovery, so their expiry is applied
	// before the logical pass below: a failure on the logical side must not
	// keep expired recovery points alive.
	if !plan.Empty() {
		if err := objectstore.ApplyBackupExpiry(ctx, storeClient, *store, plan); err != nil {
			return err
		}
		if err := objectstore.ApplyBinlogExpiry(ctx, binlogClient, *binlogStore, plan); err != nil {
			return err
		}
		// Snapshots expire after the archive: the horizon never depends on an
		// expired one, so a failure here only delays their deletion.
		if err := r.expireSnapshotBackups(ctx, cluster, plan.DeleteSnapshotBackups); err != nil {
			return err
		}
		msg := fmt.Sprintf(
			"Retention (%s) removed %d base backup(s), %d volume snapshot backup(s) and %d archived binlog(s); horizon %s",
			backup.RetentionPolicy, len(plan.DeleteBackupPrefixes), len(plan.DeleteSnapshotBackups),
			len(plan.DeleteBinlogKeys)/2, plan.Horizon.UTC().Format(time.RFC3339))
		log.Info("Applied backup retention", "deletedBackups", len(plan.DeleteBackupPrefixes),
			"deletedSnapshotBackups", len(plan.DeleteSnapshotBackups), "deletedBinlogs", len(plan.DeleteBinlogKeys)/2)
		r.Recorder.Event(cluster, corev1.EventTypeNormal, "BackupRetention", msg)
	}

	// The primary's archiver is the index's only writer (design 047): ask it
	// to drop the expired files the index still lists, and the entries whose
	// files are gone. A later pass deletes the expired files once the index no
	// longer lists them.
	if err := requestIndexDrops(ctx, binlogClient, *binlogStore, cluster.Name, binlogKeys, index,
		previous, &plan.Request); err != nil {
		return err
	}

	// Logical backups expire on the same window but on their own: they never
	// anchor recovery, so they neither move the horizon nor keep binlogs.
	expiredDumps := objectstore.PlanLogicalRetention(logical, cutoff)
	for _, prefix := range expiredDumps {
		if err := storeClient.RemovePrefix(ctx, store.Bucket, prefix); err != nil {
			return err
		}
	}
	if len(expiredDumps) > 0 {
		log.Info("Applied logical backup retention", "deletedLogicalBackups", len(expiredDumps))
		r.Recorder.Event(cluster, corev1.EventTypeNormal, "BackupRetention", fmt.Sprintf(
			"Retention (%s) removed %d logical backup(s)", backup.RetentionPolicy, len(expiredDumps)))
	}

	// Stamp the run time even on a no-op pass so the throttle holds.
	return r.stampRetentionRun(ctx, cluster)
}

// stampRetentionRun records the pass's run time for the throttle.
func (r *ClusterReconciler) stampRetentionRun(ctx context.Context, cluster *mysqlv1alpha1.Cluster) error {
	return r.updateStatus(ctx, cluster, func(s *mysqlv1alpha1.ClusterStatus) {
		now := metav1.Now()
		s.LastRetentionRunTime = &now
	})
}

// snapshotRetentionEntries lists the cluster's completed volume-snapshot
// Backups that retention plans over.
func (r *ClusterReconciler) snapshotRetentionEntries(
	ctx context.Context, cluster *mysqlv1alpha1.Cluster,
) ([]objectstore.SnapshotEntry, error) {
	var backups mysqlv1alpha1.BackupList
	if err := r.List(ctx, &backups, client.InNamespace(cluster.Namespace)); err != nil {
		return nil, err
	}
	var entries []objectstore.SnapshotEntry
	for i := range backups.Items {
		b := &backups.Items[i]
		if b.Spec.Cluster.Name != cluster.Name || !b.IsVolumeSnapshot() || !b.DeletionTimestamp.IsZero() ||
			b.Status.Phase != mysqlv1alpha1.BackupPhaseCompleted || b.Status.StartedAt == nil || b.Status.StoppedAt == nil {
			continue
		}
		entries = append(entries, objectstore.SnapshotEntry{
			BackupName:  b.Name,
			StartedAt:   b.Status.StartedAt.Time,
			CompletedAt: b.Status.StoppedAt.Time,
			AnchorGTID:  b.Status.EndGTID,
		})
	}
	return entries, nil
}

// expireSnapshotBackups deletes expired volume-snapshot Backups with their
// VolumeSnapshots, whatever their reclaimPolicy, as retention deletes an
// expired object-store archive.
func (r *ClusterReconciler) expireSnapshotBackups(ctx context.Context, cluster *mysqlv1alpha1.Cluster, names []string) error {
	for _, name := range names {
		if err := r.deleteSnapshotBackup(ctx, cluster.Namespace, name); err != nil {
			return err
		}
		logf.FromContext(ctx).Info("Expired volume snapshot Backup", "backup", name)
	}
	return nil
}

// deleteSnapshotBackup deletes a volume-snapshot Backup with its
// VolumeSnapshots. The Backup is marked and given the cleanup finalizer first,
// so the Backup controller deletes its VolumeSnapshots before the Backup goes,
// whatever its reclaimPolicy.
func (r *ClusterReconciler) deleteSnapshotBackup(ctx context.Context, namespace, name string) error {
	b := &mysqlv1alpha1.Backup{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, b); err != nil {
		return client.IgnoreNotFound(err)
	}
	// A Backup already being deleted takes no new finalizer: it goes with
	// whatever cleanup it was deleted with.
	if !b.DeletionTimestamp.IsZero() {
		return nil
	}
	if b.Annotations[mysqlv1alpha1.BackupDeleteVolumeSnapshotsAnnotation] != "true" ||
		!controllerutil.ContainsFinalizer(b, backupFinalizer) {
		patch := client.MergeFrom(b.DeepCopy())
		if b.Annotations == nil {
			b.Annotations = map[string]string{}
		}
		b.Annotations[mysqlv1alpha1.BackupDeleteVolumeSnapshotsAnnotation] = "true"
		controllerutil.AddFinalizer(b, backupFinalizer)
		if err := r.Patch(ctx, b, patch); err != nil {
			return client.IgnoreNotFound(err)
		}
	}
	return client.IgnoreNotFound(r.Delete(ctx, b))
}

// listArchive lists the archived files and reads the archive index, nil when
// there is none. One listing gives the files and when each was uploaded; the
// few manifests a pass needs are read later (planRetention), only once a base
// backup expired and there may be binlogs to expire.
func listArchive(
	ctx context.Context, storeClient *objectstore.Client, store mysqlv1alpha1.S3ObjectStore, clusterName string,
) ([]objectstore.ArchivedBinlog, *objectstore.ArchiveIndex, error) {
	keys, err := objectstore.ListArchivedBinlogs(ctx, storeClient, store, clusterName)
	if err != nil {
		return nil, nil, err
	}
	index := &objectstore.ArchiveIndex{}
	exists, err := storeClient.GetJSONIfExists(ctx, store.Bucket, objectstore.ArchiveIndexKey(store, clusterName), index)
	if err != nil {
		return nil, nil, err
	}
	if !exists {
		return keys, nil, nil
	}
	return keys, index, nil
}

// planRetention plans a pass. Binlogs only expire behind an expired base
// backup, so manifests are only read once a backup did expire and there is an
// index to reflect the deletions in; most passes expire nothing and read
// none. A pass that does reads a dozen per server, not one per file (see
// objectstore.ExpiredBinlogs). A file behind the horizon is kept while a
// retained base backup's anchor lacks its transactions: one taken on a
// lagging replica anchors before it started.
func planRetention(
	ctx context.Context, storeClient *objectstore.Client, store mysqlv1alpha1.S3ObjectStore,
	backups []objectstore.BackupEntry, snapshots []objectstore.SnapshotEntry,
	archived []objectstore.ArchivedBinlog, index *objectstore.ArchiveIndex, cutoff time.Time, mariadb bool,
) (objectstore.RetentionPlan, error) {
	plan := objectstore.PlanRetentionWithSnapshots(backups, snapshots, cutoff)
	// Set before anything returns: CarryRequest holds carried files to the
	// anchors too.
	plan.Covers = objectstore.NewAnchorCovers(mariadb, index)
	if plan.Horizon.IsZero() || index == nil {
		return plan, nil
	}
	expired, err := objectstore.ExpiredBinlogs(
		ctx, objectstore.ReadBinlogManifests(storeClient, store.Bucket), archived, plan.Horizon, plan.AnchorsHold)
	if err != nil {
		return objectstore.RetentionPlan{}, err
	}
	plan.ExpireBinlogs(expired, index)
	return plan, nil
}

// retentionCredentialsRefused returns the event reason for an object-store
// error that no retry fixes, or "" for any other error.
func retentionCredentialsRefused(err error) string {
	switch {
	case errors.Is(err, objectstore.ErrAmbientCredentialsDisabled):
		return eventObjectStoreCredentialsRequired
	case errors.Is(err, objectstore.ErrCredentialsSecretRefused):
		return reasonObjectStoreCredentialsRefused
	}
	return ""
}

// skipRetention reports a retention pass that will not run and stamps the run
// time anyway, so the throttle holds and the warning repeats once an interval.
func (r *ClusterReconciler) skipRetention(
	ctx context.Context, cluster *mysqlv1alpha1.Cluster, reason, message string,
) error {
	logf.FromContext(ctx).Info("Skipped backup retention", "reason", reason, "message", message)
	if r.Recorder != nil {
		r.Recorder.Event(cluster, corev1.EventTypeWarning, reason, message)
	}
	return r.updateStatus(ctx, cluster, func(s *mysqlv1alpha1.ClusterStatus) {
		now := metav1.Now()
		s.LastRetentionRunTime = &now
	})
}

// retentionOwnership returns why retention must not delete anything, or "" when
// every location it would delete from is proven to be this cluster's.
//
// Cluster names are only unique per namespace, so the key layout alone cannot
// tell this cluster's archive from another namespace's same-named one at the
// same bucket and path. Proof is an object at the location that carries uid:
// the archive index, or a base or logical backup manifest. Only this
// cluster's workers stamp it, and they write under the cluster's own
// credentials, so a Cluster pointed at a store it cannot write to never
// proves ownership of it. A location with nothing to delete needs no proof.
func retentionOwnership(
	uid string,
	sameLocation bool,
	backups []objectstore.BackupEntry,
	logical []objectstore.LogicalBackupEntry,
	archivedBinlogs int,
	index *objectstore.ArchiveIndex,
) string {
	if uid == "" {
		return "the Cluster has no UID"
	}
	backupsOwned := false
	for _, b := range backups {
		backupsOwned = backupsOwned || b.Meta.ClusterUID == uid
	}
	for _, l := range logical {
		backupsOwned = backupsOwned || l.Meta.ClusterUID == uid
	}
	archiveOwned := index != nil && index.ClusterUID == uid
	if sameLocation {
		backupsOwned = backupsOwned || archiveOwned
		archiveOwned = backupsOwned
	}

	if !backupsOwned && len(backups)+len(logical) > 0 {
		return "no backup manifest or archive index at the backup store carries this Cluster's UID, " +
			"so its backups may belong to another cluster with the same name. " +
			"The next backup or archived binary log taken by this Cluster proves the store is its own"
	}
	if !archiveOwned && (archivedBinlogs > 0 || index != nil) {
		return "the binary-log archive index does not carry this Cluster's UID, " +
			"so the archive may belong to another cluster with the same name. " +
			"The next binary log this Cluster archives proves the archive is its own"
	}
	return ""
}

// requestIndexDrops completes the retention request with the index entries
// whose files are gone (see objectstore.RequestDanglingIndexEntries) and
// writes it for the archiver to apply. The request is rebuilt on every pass
// from the expired files, the previous request and the index, so writing it
// also withdraws what the archiver already applied. Without an index there is
// nothing to drop.
func requestIndexDrops(
	ctx context.Context, storeClient *objectstore.Client, store mysqlv1alpha1.S3ObjectStore, clusterName string,
	keys []objectstore.BinlogKeys, index *objectstore.ArchiveIndex,
	previous objectstore.RetentionRequest, request *objectstore.RetentionRequest,
) error {
	if index == nil {
		return nil
	}
	dangling, err := objectstore.RequestDanglingIndexEntries(ctx, storeClient, store, clusterName, keys, index, request)
	if err != nil {
		return err
	}
	for _, names := range request.Binlogs {
		slices.Sort(names)
	}
	for _, names := range request.Dangling {
		slices.Sort(names)
	}
	// Writing an unchanged request each hour would cost a PUT for nothing.
	if !sameRequest(previous, *request) {
		request.RequestedAt = time.Now().UTC()
		err := storeClient.PutJSON(ctx, store.Bucket, objectstore.RetentionRequestKey(store, clusterName), request)
		if err != nil {
			return err
		}
	}
	if !request.Empty() {
		logf.FromContext(ctx).Info("Asked the archiver to drop archive index entries",
			"entries", requestedEntries(*request), "dangling", dangling)
	}
	return nil
}

// sameRequest reports whether two retention requests name the same files.
func sameRequest(a, b objectstore.RetentionRequest) bool {
	return sameFiles(a.Binlogs, b.Binlogs) && sameFiles(a.Dangling, b.Dangling)
}

// sameFiles reports whether two per-segment file lists name the same files.
func sameFiles(a, b map[string][]string) bool {
	count := func(m map[string][]string) int {
		n := 0
		for _, names := range m {
			n += len(names)
		}
		return n
	}
	if count(a) != count(b) {
		return false
	}
	for uuid, names := range a {
		if !slices.Equal(names, b[uuid]) {
			return false
		}
	}
	return true
}

// requestedEntries counts the files a retention request names.
func requestedEntries(request objectstore.RetentionRequest) int {
	n := 0
	for _, names := range request.Binlogs {
		n += len(names)
	}
	return n
}
