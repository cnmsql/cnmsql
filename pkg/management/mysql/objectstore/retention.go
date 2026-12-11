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

package objectstore

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
)

// SelectLatestBackup returns the backup entry with the most recent CompletedAt.
// It errors when the slice is empty.
func SelectLatestBackup(entries []BackupEntry) (BackupEntry, error) {
	if len(entries) == 0 {
		return BackupEntry{}, fmt.Errorf("no base backups found in object store")
	}
	latest := entries[0]
	for _, entry := range entries[1:] {
		if entry.Meta.CompletedAt.After(latest.Meta.CompletedAt) {
			latest = entry
		}
	}
	return latest, nil
}

// FindBackupByID returns the backup entry whose manifest BackupID matches id. It
// errors when no entry matches.
func FindBackupByID(entries []BackupEntry, id string) (BackupEntry, error) {
	for _, entry := range entries {
		if entry.Meta.BackupID == id {
			return entry, nil
		}
	}
	return BackupEntry{}, fmt.Errorf("no base backup with backupID %q found in object store", id)
}

// BackupEntry pairs a base backup's directory prefix with its manifest.
type BackupEntry struct {
	// Prefix is the object-store key prefix of the backup directory (trailing
	// slash), holding the archive and its metadata.json.
	Prefix string
	// Meta is the backup's manifest.
	Meta BackupMetadata
}

// SnapshotEntry is a completed volume-snapshot Backup (design 045): a base
// backup that lives in the Kubernetes cluster rather than the object store,
// and anchors point-in-time recovery the same way.
type SnapshotEntry struct {
	// BackupName is the Backup object's name.
	BackupName string
	// StartedAt and CompletedAt are the Backup's start and completion times.
	StartedAt   time.Time
	CompletedAt time.Time
	// AnchorGTID is the Backup's anchor (status.endGTID), the GTID position of
	// its consistent point. Empty when unknown: a cold snapshot completed
	// without reading it.
	AnchorGTID string
}

// RetentionPlan is the pure decision of a retention pass: which base backups and
// binlog files to delete, and which index entries to ask the archiver to drop.
type RetentionPlan struct {
	// DeleteBackupPrefixes are the backup directory prefixes to remove wholesale.
	DeleteBackupPrefixes []string
	// DeleteSnapshotBackups are the volume-snapshot Backups to delete, with
	// their VolumeSnapshots.
	DeleteSnapshotBackups []string
	// DeleteBinlogKeys are the object keys to remove: each file's key followed
	// by its manifest's. Only expired files the index no longer lists are
	// deleted, so the index never references a deleted file.
	DeleteBinlogKeys []string
	// Request names the expired files the index still lists. The archiver, the
	// index's only writer, drops them, and a later pass deletes them (design
	// 047).
	Request RetentionRequest
	// Horizon is the recovery horizon: the oldest retained base backup's start
	// time, volume snapshots included. Binlogs ending before it are
	// uncoverable. Zero when nothing expired.
	Horizon time.Time
	// Retained is the same oldest retained start whether or not anything
	// expired: what a file requested on an earlier pass must still end before
	// to be deleted now (see CarryRequest). Zero with no base backup at all.
	Retained time.Time
	// Anchors are the known anchors of the retained base backups, volume
	// snapshots included. A binlog behind the horizon expires only once each
	// of them holds its transactions (see AnchorsHold).
	Anchors []string
	// Covers compares an anchor with a file's GTIDs (see NewAnchorCovers).
	// Nil judges binlogs by the horizon alone.
	Covers AnchorCovers
	// deleting holds the binlog keys already in DeleteBinlogKeys.
	deleting map[string]bool
}

// deleteFile adds a file and then its manifest to the deletes, once.
func (plan *RetentionPlan) deleteFile(keys BinlogKeys) {
	if plan.deleting[keys.ManifestKey] {
		return
	}
	if plan.deleting == nil {
		plan.deleting = map[string]bool{}
	}
	plan.deleting[keys.ManifestKey] = true
	plan.DeleteBinlogKeys = append(plan.DeleteBinlogKeys, keys.BinlogKey, keys.ManifestKey)
}

// Empty reports whether the plan would delete nothing.
func (p RetentionPlan) Empty() bool {
	return len(p.DeleteBackupPrefixes) == 0 && len(p.DeleteBinlogKeys) == 0 && len(p.DeleteSnapshotBackups) == 0
}

// PlanRetention plans which base backups a retention pass expires, and the
// recovery horizon that leaves. It is pure so the keep/expire policy is
// exhaustively unit-testable.
//
// Policy (CloudNativePG-parity, GTID-adapted, anchor-horizon binlog GC):
//   - A base backup expires when CompletedAt < cutoff.
//   - The most recent base backup is always retained (the floor), even if
//     expired — a cluster must always have something to recover from.
//   - The recovery horizon is the oldest retained base backup's StartedAt. A
//     binlog file whose last event predates the horizon, and whose
//     transactions every retained base backup's known anchor already holds
//     (AnchorsHold), is uncoverable: no retained base needs it applied.
//     ExpiredBinlogs finds those files and ExpireBinlogs adds them to the
//     plan. The horizon is zero, and no binlog expires, unless a base backup
//     did.
func PlanRetention(backups []BackupEntry, cutoff time.Time) RetentionPlan {
	return PlanRetentionWithSnapshots(backups, nil, cutoff)
}

// PlanRetentionWithSnapshots is PlanRetention over both kinds of base backup:
// those in the object store and volume snapshots. Each kind expires on the
// same cutoff and keeps its own floor, its most recent backup: snapshots live
// in the Kubernetes cluster, so a recent one must not expire the last
// object-store backup a cluster can be recovered from elsewhere. The horizon
// is the oldest StartedAt across what both kinds retain, so the archive keeps
// the binlogs any retained snapshot needs for point-in-time recovery.
func PlanRetentionWithSnapshots(backups []BackupEntry, snapshots []SnapshotEntry, cutoff time.Time) RetentionPlan {
	var plan RetentionPlan
	var horizon time.Time
	retain := func(startedAt time.Time, anchor string) {
		if horizon.IsZero() || startedAt.Before(horizon) {
			horizon = startedAt
		}
		if anchor != "" {
			plan.Anchors = append(plan.Anchors, anchor)
		}
	}

	sortedBackups := slices.Clone(backups)
	sort.SliceStable(sortedBackups, func(i, j int) bool {
		return sortedBackups[i].Meta.CompletedAt.Before(sortedBackups[j].Meta.CompletedAt)
	})
	for i, entry := range sortedBackups {
		if i != len(sortedBackups)-1 && entry.Meta.CompletedAt.Before(cutoff) {
			plan.DeleteBackupPrefixes = append(plan.DeleteBackupPrefixes, entry.Prefix)
			continue
		}
		retain(entry.Meta.StartedAt, entry.Meta.AnchorGTID)
	}

	sortedSnapshots := slices.Clone(snapshots)
	sort.SliceStable(sortedSnapshots, func(i, j int) bool {
		return sortedSnapshots[i].CompletedAt.Before(sortedSnapshots[j].CompletedAt)
	})
	for i, entry := range sortedSnapshots {
		if i != len(sortedSnapshots)-1 && entry.CompletedAt.Before(cutoff) {
			plan.DeleteSnapshotBackups = append(plan.DeleteSnapshotBackups, entry.BackupName)
			continue
		}
		retain(entry.StartedAt, entry.AnchorGTID)
	}

	plan.Retained = horizon
	// Nothing expired: leave binlogs alone (the oldest backup still covers the
	// whole archive). With no backup at all there is no horizon to anchor on,
	// and the archive is never stranded.
	if len(plan.DeleteBackupPrefixes) == 0 && len(plan.DeleteSnapshotBackups) == 0 {
		return plan
	}
	plan.Horizon = horizon
	return plan
}

// ExpireBinlogs adds to the plan the archived files found behind its horizon
// (ExpiredBinlogs): the ones the index still lists to the request, the others
// to the deletes.
//
// A file leaves the index before it leaves the store. The index is only
// written by the primary's archiver, so retention asks it to drop the entry and
// deletes the file on a pass whose index read no longer lists it. A stale read
// lists more, which only delays the delete.
//
// A nil index parks the whole pass. The index is the only record tying archived
// files to timeline segments, and deleting without one could take files a lost
// index would list again once the archiver restores it. Keeping binlogs the
// horizon calls uncoverable only costs storage, and the stall clears itself.
func (plan *RetentionPlan) ExpireBinlogs(expired []ArchivedBinlog, index *ArchiveIndex) {
	if plan.Horizon.IsZero() || index == nil {
		return
	}
	for _, file := range expired {
		if index.Lists(file.ServerUUID, file.Name) {
			plan.Request.Add(file.ServerUUID, file.Name)
			continue
		}
		plan.deleteFile(file.Keys)
	}
}

// ManifestLookup reads one archived file's manifest, reporting false when it
// is not in the store.
type ManifestLookup func(ctx context.Context, keys BinlogKeys) (BinlogMetadata, bool, error)

// LookupBinlogManifests returns the ManifestLookup of the archive in bucket.
func LookupBinlogManifests(client *Client, bucket string) ManifestLookup {
	return func(ctx context.Context, keys BinlogKeys) (BinlogMetadata, bool, error) {
		var meta BinlogMetadata
		found, err := client.GetJSONIfExists(ctx, bucket, keys.ManifestKey, &meta)
		return meta, found, err
	}
}

// CarryRequest takes over the files the previous pass requested. Binlogs only
// expire in the pass whose base backup expired, so a file that pass asked the
// archiver to drop is not found expired again: the ones the index still lists
// stay requested, and the ones it no longer lists and the store still holds
// are deleted now. A nil index parks it, as in ExpireBinlogs.
//
// Nothing is carried on the previous request's word alone. Each file must
// still be expired by its manifest: its last event before the oldest retained
// base backup's start, and its transactions held by every retained base
// backup's known anchor (AnchorsHold). A file requested as dangling is not
// carried at all (RequestDanglingIndexEntries finds it again while it is), nor
// is one whose manifest is gone: either may be shipped again, and a request
// carried over it would have the archiver drop, and this pass delete, a file
// recovery needs.
func (plan *RetentionPlan) CarryRequest(
	ctx context.Context, previous RetentionRequest, archived []ArchivedBinlog, index *ArchiveIndex,
	lookup ManifestLookup,
) error {
	if index == nil || plan.Retained.IsZero() {
		return nil
	}
	stored := make(map[string]BinlogKeys, len(archived))
	for _, file := range archived {
		stored[file.ServerUUID+"/"+file.Name] = file.Keys
	}
	for _, uuid := range slices.Sorted(maps.Keys(previous.Binlogs)) {
		for _, name := range previous.Binlogs[uuid] {
			if previous.IsDangling(uuid, name) {
				continue
			}
			// The listing finds a file by its manifest: one it lacks has none
			// (or landed since, and is not expired).
			keys, held := stored[uuid+"/"+name]
			if !held {
				continue
			}
			meta, found, err := lookup(ctx, keys)
			if err != nil {
				return err
			}
			if !found || meta.LastEventTime.IsZero() || !meta.LastEventTime.Before(plan.Retained) ||
				!plan.AnchorsHold(meta) {
				continue
			}
			if index.Lists(uuid, name) {
				plan.Request.Add(uuid, name)
				continue
			}
			plan.deleteFile(keys)
		}
	}
	return nil
}

// ListBaseBackups walks a cluster's backup prefix and reads every base backup
// manifest. Binlog manifests (which live under the same cluster prefix but a
// different sub-path) are excluded by matching only metadata.json objects.
func ListBaseBackups(
	ctx context.Context,
	client *Client,
	store mysqlv1alpha1.S3ObjectStore,
	clusterName string,
) ([]BackupEntry, error) {
	prefix := ClusterPrefix(store, clusterName)
	objects, err := client.ListObjects(ctx, store.Bucket, prefix, true)
	if err != nil {
		return nil, err
	}
	var entries []BackupEntry
	for _, object := range objects {
		if !strings.HasSuffix(object.Key, "/"+BackupMetadataName) {
			continue
		}
		var meta BackupMetadata
		if err := client.GetJSON(ctx, store.Bucket, object.Key, &meta); err != nil {
			return nil, err
		}
		entries = append(entries, BackupEntry{
			Prefix: strings.TrimSuffix(object.Key, BackupMetadataName),
			Meta:   meta,
		})
	}
	return entries, nil
}

// ListArchivedBinlogs walks a cluster's binlog archive and returns every
// archived file, skipping the per-segment status and cluster index objects. It
// is one listing: no manifest is read.
func ListArchivedBinlogs(
	ctx context.Context,
	client *Client,
	store mysqlv1alpha1.S3ObjectStore,
	clusterName string,
) ([]ArchivedBinlog, error) {
	prefix := BinlogPrefix(store, clusterName)
	objects, err := client.ListObjects(ctx, store.Bucket, prefix, true)
	if err != nil {
		return nil, err
	}
	var files []ArchivedBinlog
	for _, object := range objects {
		// A file's manifest is at <server uuid>/<name><suffix>.
		serverUUID, manifest, ok := strings.Cut(strings.TrimPrefix(object.Key, prefix), "/")
		name, isManifest := strings.CutSuffix(manifest, BinlogManifestSuffix)
		if !ok || !isManifest || strings.Contains(manifest, "/") || manifest == ArchiveStatusName {
			continue
		}
		files = append(files, ArchivedBinlog{
			Keys: BinlogKeys{
				BinlogKey:   strings.TrimSuffix(object.Key, BinlogManifestSuffix),
				ManifestKey: object.Key,
			},
			ServerUUID: serverUUID,
			Name:       name,
			UploadedAt: object.LastModified,
		})
	}
	return files, nil
}

// ReadBinlogManifests returns the ManifestReader of the archive in bucket.
func ReadBinlogManifests(client *Client, bucket string) ManifestReader {
	return func(ctx context.Context, keys BinlogKeys) (BinlogMetadata, error) {
		var meta BinlogMetadata
		err := client.GetJSON(ctx, bucket, keys.ManifestKey, &meta)
		return meta, err
	}
}

// binlogDeleteConcurrency is how many archived binlogs a retention pass deletes
// at once. Each is one request per object rather than a RemoveKeys batch, so
// that a file is always gone before its manifest.
const binlogDeleteConcurrency = 8

// ApplyBackupExpiry deletes the expired base backups from the store holding
// them. It runs before ApplyBinlogExpiry so a failure on the binlog side never
// keeps an expired recovery point alive.
func ApplyBackupExpiry(
	ctx context.Context,
	client *Client,
	store mysqlv1alpha1.S3ObjectStore,
	plan RetentionPlan,
) error {
	for _, prefix := range plan.DeleteBackupPrefixes {
		if err := client.RemovePrefix(ctx, store.Bucket, prefix); err != nil {
			return err
		}
	}
	return nil
}

// ApplyBinlogExpiry deletes the uncoverable binlogs the index no longer lists
// from the archive store.
//
// Files are deleted binlogDeleteConcurrency at a time, each one's manifest
// after the file: the listing finds a file by its manifest, so a manifest
// deleted first would leave a file no later pass sees.
func ApplyBinlogExpiry(
	ctx context.Context,
	client *Client,
	store mysqlv1alpha1.S3ObjectStore,
	plan RetentionPlan,
) error {
	deletes, deleteCtx := errgroup.WithContext(ctx)
	deletes.SetLimit(binlogDeleteConcurrency)
	for file := range slices.Chunk(plan.DeleteBinlogKeys, 2) {
		deletes.Go(func() error {
			for _, key := range file {
				if err := client.Remove(deleteCtx, store.Bucket, key); err != nil {
					return err
				}
			}
			return nil
		})
	}
	return deletes.Wait()
}

// Exister reports whether an object is in the store.
type Exister interface {
	Exists(ctx context.Context, bucket, key string) (bool, error)
}

// RequestDanglingIndexEntries adds to request the files the index lists whose
// manifest is gone, and returns how many it added.
//
// The index can list a deleted file when it was loaded from a copy older than
// the request that dropped it (a stale read at promotion, or an archiver that
// predates design 047). keys is the listing of archived files the retention
// pass already made; an entry it lacks is requested only once a direct look
// confirms the manifest is gone, since a file archived after the listing is in
// the index and not in the listing.
func RequestDanglingIndexEntries(
	ctx context.Context, store Exister, objectStore mysqlv1alpha1.S3ObjectStore, clusterName string,
	keys []BinlogKeys, index *ArchiveIndex, request *RetentionRequest,
) (int, error) {
	if index == nil {
		return 0, nil
	}
	listed := make(map[BinlogKeys]struct{}, len(keys))
	for _, k := range keys {
		listed[k] = struct{}{}
	}
	count := 0
	for _, seg := range index.Segments {
		for _, name := range seg.Binlogs {
			keys, err := BuildBinlogKeys(objectStore, clusterName, seg.ServerUUID, name)
			if err != nil {
				return 0, err
			}
			if _, ok := listed[keys]; ok {
				continue
			}
			exists, err := store.Exists(ctx, objectStore.Bucket, keys.ManifestKey)
			if err != nil {
				return 0, err
			}
			if exists {
				continue
			}
			request.AddDangling(seg.ServerUUID, name)
			count++
		}
	}
	return count, nil
}
