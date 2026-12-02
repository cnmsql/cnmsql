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
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
)

func backup(prefix string, started, completed time.Time) BackupEntry {
	return BackupEntry{
		Prefix: prefix,
		Meta:   BackupMetadata{StartedAt: started, CompletedAt: completed},
	}
}

// expiredBinlog is a server's binlog.000001, as ExpiredBinlogs returns a file
// it found behind the horizon.
func expiredBinlog(uuid string) ArchivedBinlog {
	const name = "binlog.000001"
	return ArchivedBinlog{
		Keys:       BinlogKeys{BinlogKey: uuid + "/" + name, ManifestKey: uuid + "/" + name + ".json"},
		ServerUUID: uuid,
		Name:       name,
	}
}

func TestPlanRetention(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 13, 12, 0, 0, 0, time.UTC)
	day := 24 * time.Hour
	cutoff := now.Add(-7 * day) // keep last 7 days

	const uuid = "11111111-1111-1111-1111-111111111111"

	t.Run("no backups leaves binlogs untouched", func(t *testing.T) {
		t.Parallel()
		plan := PlanRetention(nil, cutoff)
		plan.ExpireBinlogs([]ArchivedBinlog{expiredBinlog(uuid)}, &ArchiveIndex{})
		if !plan.Empty() {
			t.Fatalf("expected empty plan, got %+v", plan)
		}
	})

	t.Run("nothing expired keeps all", func(t *testing.T) {
		t.Parallel()
		backups := []BackupEntry{
			backup("c/b1/", now.Add(-3*day), now.Add(-3*day)),
			backup("c/b2/", now.Add(-1*day), now.Add(-1*day)),
		}
		plan := PlanRetention(backups, cutoff)
		if !plan.Empty() {
			t.Fatalf("expected empty plan, got %+v", plan)
		}
	})

	t.Run("expired deleted, newest kept as floor", func(t *testing.T) {
		t.Parallel()
		// All three are older than the window; newest (b3) must survive.
		backups := []BackupEntry{
			backup("c/b1/", now.Add(-30*day), now.Add(-30*day)),
			backup("c/b3/", now.Add(-10*day), now.Add(-10*day)),
			backup("c/b2/", now.Add(-20*day), now.Add(-20*day)),
		}
		plan := PlanRetention(backups, cutoff)
		if got := plan.DeleteBackupPrefixes; len(got) != 2 {
			t.Fatalf("expected 2 deleted, got %v", got)
		}
		for _, p := range plan.DeleteBackupPrefixes {
			if p == "c/b3/" {
				t.Fatalf("newest backup b3 must be retained, got deleted")
			}
		}
		// Horizon = oldest retained (b3) start.
		if !plan.Horizon.Equal(now.Add(-10 * day)) {
			t.Fatalf("horizon = %v, want %v", plan.Horizon, now.Add(-10*day))
		}
	})

	t.Run("binlog GC by anchor horizon asks the archiver first", func(t *testing.T) {
		t.Parallel()
		// b_old expires; b_new retained with start at -2d → horizon -2d.
		backups := []BackupEntry{
			backup("c/b_old/", now.Add(-20*day), now.Add(-20*day)),
			backup("c/b_new/", now.Add(-2*day), now.Add(-2*day)),
		}
		index := &ArchiveIndex{
			ClusterName: "c",
			Segments: []ArchiveSegment{{
				ServerUUID: uuid,
				Binlogs:    []string{"binlog.000001", "binlog.000002", "binlog.000003"},
			}},
		}
		plan := PlanRetention(backups, cutoff)
		plan.ExpireBinlogs([]ArchivedBinlog{expiredBinlog(uuid)}, index)

		if len(plan.DeleteBackupPrefixes) != 1 || plan.DeleteBackupPrefixes[0] != "c/b_old/" {
			t.Fatalf("deleted backups = %v", plan.DeleteBackupPrefixes)
		}
		// The index still lists it: the archiver drops it first, and a later
		// pass deletes it.
		if len(plan.DeleteBinlogKeys) != 0 {
			t.Fatalf("deleted binlog keys = %v, want none while the index lists the file", plan.DeleteBinlogKeys)
		}
		if want := []string{"binlog.000001"}; !slices.Equal(plan.Request.Binlogs[uuid], want) {
			t.Fatalf("requested = %v, want %v", plan.Request.Binlogs, want)
		}

		// Once the index no longer lists it, the file goes: its file, then its
		// manifest.
		index.Segments[0].Binlogs = []string{"binlog.000002", "binlog.000003"}
		plan = PlanRetention(backups, cutoff)
		plan.ExpireBinlogs([]ArchivedBinlog{expiredBinlog(uuid)}, index)
		wantKeys := []string{uuid + "/binlog.000001", uuid + "/binlog.000001.json"}
		if !slices.Equal(plan.DeleteBinlogKeys, wantKeys) {
			t.Fatalf("deleted binlog keys = %v, want %v", plan.DeleteBinlogKeys, wantKeys)
		}
		if !plan.Request.Empty() {
			t.Fatalf("requested = %v, want nothing once the index dropped it", plan.Request.Binlogs)
		}
	})

	t.Run("missing index parks binlog GC", func(t *testing.T) {
		t.Parallel()
		// Same shape as the case above, but the archive index is gone. The expired
		// base backup still goes; every binlog must survive, however far it sits
		// behind the horizon, because nothing is left to record its removal.
		backups := []BackupEntry{
			backup("c/b_old/", now.Add(-20*day), now.Add(-20*day)),
			backup("c/b_new/", now.Add(-2*day), now.Add(-2*day)),
		}
		plan := PlanRetention(backups, cutoff)
		plan.ExpireBinlogs([]ArchivedBinlog{expiredBinlog(uuid)}, nil)

		if len(plan.DeleteBackupPrefixes) != 1 || plan.DeleteBackupPrefixes[0] != "c/b_old/" {
			t.Fatalf("deleted backups = %v, want [c/b_old/]", plan.DeleteBackupPrefixes)
		}
		if len(plan.DeleteBinlogKeys) != 0 {
			t.Fatalf("deleted binlog keys = %v, want none without an index", plan.DeleteBinlogKeys)
		}
		if !plan.Request.Empty() {
			t.Fatalf("requested = %v, want nothing without an index", plan.Request.Binlogs)
		}
	})

	t.Run("segment emptied is dropped from index", func(t *testing.T) {
		t.Parallel()
		backups := []BackupEntry{
			backup("c/b_old/", now.Add(-20*day), now.Add(-20*day)),
			backup("c/b_new/", now.Add(-2*day), now.Add(-2*day)),
		}
		oldUUID := "22222222-2222-2222-2222-222222222222"
		index := &ArchiveIndex{
			ClusterName: "c",
			Segments: []ArchiveSegment{
				{ServerUUID: oldUUID, Binlogs: []string{"binlog.000001"}},
				{ServerUUID: uuid, Binlogs: []string{"binlog.000007"}},
			},
		}
		plan := PlanRetention(backups, cutoff)
		plan.ExpireBinlogs([]ArchivedBinlog{expiredBinlog(oldUUID)}, index)
		if !plan.Request.Apply(index) || len(index.Segments) != 1 {
			t.Fatalf("expected one segment left, got %+v", index.Segments)
		}
		if index.Segments[0].ServerUUID != uuid {
			t.Fatalf("wrong segment retained: %s", index.Segments[0].ServerUUID)
		}
	})
}

const emptyListing = `<?xml version="1.0" encoding="UTF-8"?>` +
	`<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`

// recordingS3 accepts every request and records "METHOD /path".
func recordingS3(t *testing.T) (*httptest.Server, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var seen []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.Method+" "+r.URL.Path)
		mu.Unlock()
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/"+ArchiveIndexName) && r.Method != http.MethodPut {
			w.Header().Set("ETag", `"v1"`)
			w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
			_, _ = w.Write([]byte(`{"clusterName":"demo","segments":[{"serverUUID":"u","binlogs":["binlog.000001"]}]}`))
			return
		}
		_, _ = w.Write([]byte(emptyListing))
	}))
	t.Cleanup(server.Close)
	return server, func() []string { mu.Lock(); defer mu.Unlock(); return slices.Clone(seen) }
}

func testClient(t *testing.T, endpoint string) *Client {
	t.Helper()
	c, err := NewClient(Config{Endpoint: endpoint, ForcePathStyle: true, AccessKeyID: "k", SecretAccessKey: "s"})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestApplyExpirySplitsStores(t *testing.T) {
	baseSrv, baseSeen := recordingS3(t)
	logSrv, logSeen := recordingS3(t)
	baseStore := mysqlv1alpha1.S3ObjectStore{Bucket: "backups", Path: "base"}
	logStore := mysqlv1alpha1.S3ObjectStore{Bucket: "binlogs", Path: "archive"}
	plan := RetentionPlan{
		DeleteBinlogKeys: []string{"archive/demo/binlogs/u/binlog.000001", "archive/demo/binlogs/u/binlog.000001.json"},
	}

	if err := ApplyBackupExpiry(context.Background(), testClient(t, baseSrv.URL), baseStore, plan); err != nil {
		t.Fatal(err)
	}
	if err := ApplyBinlogExpiry(context.Background(), testClient(t, logSrv.URL), logStore, plan); err != nil {
		t.Fatal(err)
	}

	if got := baseSeen(); len(got) != 0 {
		t.Fatalf("base store must not see binlog requests, got %v", got)
	}
	got := logSeen()
	for _, want := range []string{
		"DELETE /binlogs/archive/demo/binlogs/u/binlog.000001",
		"DELETE /binlogs/archive/demo/binlogs/u/binlog.000001.json",
	} {
		if !slices.Contains(got, want) {
			t.Fatalf("binlog store requests %v missing %q", got, want)
		}
	}
	for _, req := range got {
		if strings.HasSuffix(req, "/"+ArchiveIndexName) {
			t.Fatalf("retention touched the archive index: %v", got)
		}
	}
}

func snapshotEntry(name string, started, completed time.Time) SnapshotEntry {
	return SnapshotEntry{BackupName: name, StartedAt: started, CompletedAt: completed}
}

func TestPlanRetentionWithSnapshots(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 13, 12, 0, 0, 0, time.UTC)
	day := 24 * time.Hour
	cutoff := now.Add(-7 * day)

	t.Run("a retained snapshot holds the horizon back", func(t *testing.T) {
		t.Parallel()
		backups := []BackupEntry{
			backup("c/b1/", now.Add(-30*day), now.Add(-30*day)),
			backup("c/b2/", now.Add(-1*day), now.Add(-1*day)),
		}
		snapshots := []SnapshotEntry{snapshotEntry("snap-recent", now.Add(-3*day), now.Add(-3*day))}
		plan := PlanRetentionWithSnapshots(backups, snapshots, cutoff)
		if !slices.Equal(plan.DeleteBackupPrefixes, []string{"c/b1/"}) || len(plan.DeleteSnapshotBackups) != 0 {
			t.Fatalf("plan = %+v", plan)
		}
		if want := now.Add(-3 * day); !plan.Horizon.Equal(want) {
			t.Fatalf("horizon = %v, want the retained snapshot's start %v", plan.Horizon, want)
		}
	})

	t.Run("expired snapshots go, the newest snapshot stays", func(t *testing.T) {
		t.Parallel()
		backups := []BackupEntry{backup("c/b1/", now.Add(-2*day), now.Add(-2*day))}
		snapshots := []SnapshotEntry{
			snapshotEntry("snap-old", now.Add(-30*day), now.Add(-30*day)),
			snapshotEntry("snap-newest", now.Add(-10*day), now.Add(-10*day)),
			snapshotEntry("snap-mid", now.Add(-20*day), now.Add(-20*day)),
		}
		plan := PlanRetentionWithSnapshots(backups, snapshots, cutoff)
		got := slices.Sorted(slices.Values(plan.DeleteSnapshotBackups))
		if !slices.Equal(got, []string{"snap-mid", "snap-old"}) || len(plan.DeleteBackupPrefixes) != 0 {
			t.Fatalf("plan = %+v", plan)
		}
		if want := now.Add(-10 * day); !plan.Horizon.Equal(want) {
			t.Fatalf("horizon = %v, want the newest snapshot's start %v", plan.Horizon, want)
		}
	})

	t.Run("a newer snapshot does not expire the last object-store backup", func(t *testing.T) {
		t.Parallel()
		backups := []BackupEntry{backup("c/b1/", now.Add(-30*day), now.Add(-30*day))}
		snapshots := []SnapshotEntry{snapshotEntry("snap", now.Add(-1*day), now.Add(-1*day))}
		plan := PlanRetentionWithSnapshots(backups, snapshots, cutoff)
		if !plan.Empty() || !plan.Horizon.IsZero() {
			t.Fatalf("plan = %+v, want nothing expired", plan)
		}
	})

	t.Run("snapshots alone", func(t *testing.T) {
		t.Parallel()
		snapshots := []SnapshotEntry{
			snapshotEntry("snap-old", now.Add(-30*day), now.Add(-30*day)),
			snapshotEntry("snap-new", now.Add(-1*day), now.Add(-1*day)),
		}
		plan := PlanRetentionWithSnapshots(nil, snapshots, cutoff)
		if !slices.Equal(plan.DeleteSnapshotBackups, []string{"snap-old"}) {
			t.Fatalf("plan = %+v", plan)
		}
		if want := now.Add(-1 * day); !plan.Horizon.Equal(want) {
			t.Fatalf("horizon = %v, want %v", plan.Horizon, want)
		}
	})
}
