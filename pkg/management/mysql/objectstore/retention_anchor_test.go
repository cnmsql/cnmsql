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
	"slices"
	"testing"
	"time"
)

const (
	anchorUUID = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	errantUUID = "4f22ab58-82db-22f2-af44-d91bb0530673"
)

// lagArchive is one primary's archive around a backup taken at noon on a
// replica an hour behind: the backup's data is the primary at 11:00.
type lagArchive struct {
	files     []ArchivedBinlog
	manifests map[BinlogKeys]BinlogMetadata
}

// noon is when the lagging backup started.
var noon = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

// addFile archives file seq of uuid with the given GTIDs, last event at last
// and uploaded a minute later.
func (a *lagArchive) addFile(uuid string, seq int, gtids string, last time.Time) {
	if a.manifests == nil {
		a.manifests = map[BinlogKeys]BinlogMetadata{}
	}
	name := fmt.Sprintf("binlog.%06d", seq)
	keys := BinlogKeys{BinlogKey: uuid + "/" + name, ManifestKey: uuid + "/" + name + ".json"}
	a.manifests[keys] = BinlogMetadata{ServerUUID: uuid, BinlogName: name, GTIDSet: gtids, LastEventTime: last}
	a.files = append(a.files, ArchivedBinlog{Keys: keys, ServerUUID: uuid, Name: name, UploadedAt: last.Add(time.Minute)})
}

func (a *lagArchive) read(_ context.Context, keys BinlogKeys) (BinlogMetadata, error) {
	return a.manifests[keys], nil
}

func (a *lagArchive) lookup(_ context.Context, keys BinlogKeys) (BinlogMetadata, bool, error) {
	meta, ok := a.manifests[keys]
	return meta, ok, nil
}

// index lists every archived file.
func (a *lagArchive) index() *ArchiveIndex {
	index := &ArchiveIndex{}
	for _, f := range a.files {
		if n := len(index.Segments); n > 0 && index.Segments[n-1].ServerUUID == f.ServerUUID {
			index.Segments[n-1].Binlogs = append(index.Segments[n-1].Binlogs, f.Name)
			continue
		}
		index.Segments = append(index.Segments, ArchiveSegment{ServerUUID: f.ServerUUID, Binlogs: []string{f.Name}})
	}
	return index
}

// mysqlLagArchive holds four files of the primary: two the backup's data
// already holds, one between its anchor (11:00) and its start (noon), and
// one after its start.
func mysqlLagArchive() *lagArchive {
	a := &lagArchive{}
	a.addFile(anchorUUID, 1, anchorUUID+":1-50", noon.Add(-2*time.Hour))
	a.addFile(anchorUUID, 2, anchorUUID+":51-100", noon.Add(-time.Hour))
	a.addFile(anchorUUID, 3, anchorUUID+":101-150", noon.Add(-30*time.Minute))
	a.addFile(anchorUUID, 4, anchorUUID+":151-200", noon.Add(5*time.Minute))
	return a
}

// mariadbLagArchive is mysqlLagArchive's MariaDB twin.
func mariadbLagArchive() *lagArchive {
	a := &lagArchive{}
	a.addFile(anchorUUID, 1, "0-1-50", noon.Add(-2*time.Hour))
	a.addFile(anchorUUID, 2, "0-1-100", noon.Add(-time.Hour))
	a.addFile(anchorUUID, 3, "0-1-150", noon.Add(-30*time.Minute))
	a.addFile(anchorUUID, 4, "0-1-200", noon.Add(5*time.Minute))
	return a
}

// lagPlan expires a month-old backup and retains the lagging one, whose
// anchor is anchor.
func lagPlan(anchor string) RetentionPlan {
	old := noon.Add(-30 * 24 * time.Hour)
	backups := []BackupEntry{
		{Prefix: "old/", Meta: BackupMetadata{StartedAt: old, CompletedAt: old}},
		{Prefix: "lag/", Meta: BackupMetadata{StartedAt: noon, CompletedAt: noon.Add(time.Hour), AnchorGTID: anchor}},
	}
	return PlanRetention(backups, noon.Add(-7*24*time.Hour))
}

// expire runs a pass's binlog half: the files found expired, then the plan.
func expire(t *testing.T, plan *RetentionPlan, a *lagArchive, index *ArchiveIndex) []string {
	t.Helper()
	expired, err := ExpiredBinlogs(context.Background(), a.read, a.files, plan.Horizon, plan.AnchorsHold)
	if err != nil {
		t.Fatal(err)
	}
	plan.ExpireBinlogs(expired, index)
	names := make([]string, 0, len(expired))
	for _, f := range expired {
		names = append(names, f.Name)
	}
	return names
}

func TestRetentionKeepsBinlogsALaggingBackupNeeds(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		mariadb bool
		archive *lagArchive
		anchor  string
	}{
		{name: "mysql", archive: mysqlLagArchive(), anchor: anchorUUID + ":1-100"},
		{name: "mariadb", mariadb: true, archive: mariadbLagArchive(), anchor: "0-1-100"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			plan := lagPlan(tc.anchor)
			if !plan.Horizon.Equal(noon) {
				t.Fatalf("horizon = %v, want the lagging backup's start %v", plan.Horizon, noon)
			}
			index := tc.archive.index()
			plan.Covers = NewAnchorCovers(tc.mariadb, index)

			got := expire(t, &plan, tc.archive, index)

			want := []string{"binlog.000001", "binlog.000002"}
			if !slices.Equal(got, want) {
				t.Fatalf("expired %v, want %v: binlog.000003 ends before the backup started "+
					"but holds transactions its data lacks", got, want)
			}
			if requested := plan.Request.Binlogs[anchorUUID]; !slices.Equal(requested, want) {
				t.Fatalf("requested %v, want %v", requested, want)
			}
		})
	}
}

// The binlogs a retained snapshot needs are kept the same way: its anchor is
// the Backup's endGTID.
func TestRetentionKeepsBinlogsALaggingSnapshotNeeds(t *testing.T) {
	t.Parallel()
	a := mysqlLagArchive()
	old := noon.Add(-30 * 24 * time.Hour)
	backups := []BackupEntry{
		{Prefix: "old/", Meta: BackupMetadata{StartedAt: old, CompletedAt: old}},
		{Prefix: "new/", Meta: BackupMetadata{
			StartedAt: noon.Add(time.Hour), CompletedAt: noon.Add(2 * time.Hour), AnchorGTID: anchorUUID + ":1-200",
		}},
	}
	snapshots := []SnapshotEntry{{
		BackupName: "snap", StartedAt: noon, CompletedAt: noon.Add(time.Minute), AnchorGTID: anchorUUID + ":1-100",
	}}
	plan := PlanRetentionWithSnapshots(backups, snapshots, noon.Add(-7*24*time.Hour))
	index := a.index()
	plan.Covers = NewAnchorCovers(false, index)

	got := expire(t, &plan, a, index)

	if want := []string{"binlog.000001", "binlog.000002"}; !slices.Equal(got, want) {
		t.Fatalf("expired %v, want %v", got, want)
	}
}

// Every retained base backup's anchor counts, not only the oldest's: recovery
// to a later point starts from a later backup, which may lag more.
func TestRetentionKeepsBinlogsANewerLaggingBackupNeeds(t *testing.T) {
	t.Parallel()
	a := mysqlLagArchive()
	old := noon.Add(-30 * 24 * time.Hour)
	backups := []BackupEntry{
		{Prefix: "old/", Meta: BackupMetadata{StartedAt: old, CompletedAt: old}},
		{Prefix: "oldest-retained/", Meta: BackupMetadata{
			StartedAt: noon, CompletedAt: noon.Add(time.Minute), AnchorGTID: anchorUUID + ":1-150",
		}},
		// Taken minutes later on a replica far behind.
		{Prefix: "lagging/", Meta: BackupMetadata{
			StartedAt: noon.Add(10 * time.Minute), CompletedAt: noon.Add(20 * time.Minute), AnchorGTID: anchorUUID + ":1-100",
		}},
	}
	plan := PlanRetention(backups, noon.Add(-7*24*time.Hour))
	index := a.index()
	plan.Covers = NewAnchorCovers(false, index)

	got := expire(t, &plan, a, index)

	if want := []string{"binlog.000001", "binlog.000002"}; !slices.Equal(got, want) {
		t.Fatalf("expired %v, want %v", got, want)
	}
}

// Without an anchor to compare with, or GTIDs to compare, a file is judged by
// its time alone, as before anchors counted: expiry never stalls on them.
func TestRetentionFallsBackToTheHorizonWhenTheAnchorIsUnknown(t *testing.T) {
	t.Parallel()
	all := []string{"binlog.000001", "binlog.000002", "binlog.000003"}

	t.Run("unknown anchor", func(t *testing.T) {
		t.Parallel()
		a := mysqlLagArchive()
		plan := lagPlan("")
		index := a.index()
		plan.Covers = NewAnchorCovers(false, index)
		if got := expire(t, &plan, a, index); !slices.Equal(got, all) {
			t.Fatalf("expired %v, want %v", got, all)
		}
	})
	t.Run("unknown file GTIDs", func(t *testing.T) {
		t.Parallel()
		a := &lagArchive{}
		a.addFile(anchorUUID, 1, "", noon.Add(-2*time.Hour))
		a.addFile(anchorUUID, 2, "", noon.Add(-time.Hour))
		a.addFile(anchorUUID, 3, "", noon.Add(-30*time.Minute))
		plan := lagPlan(anchorUUID + ":1-100")
		index := a.index()
		plan.Covers = NewAnchorCovers(false, index)
		if got := expire(t, &plan, a, index); !slices.Equal(got, all) {
			t.Fatalf("expired %v, want %v", got, all)
		}
	})
	t.Run("unparsable anchor", func(t *testing.T) {
		t.Parallel()
		a := mysqlLagArchive()
		plan := lagPlan("not a gtid set")
		index := a.index()
		plan.Covers = NewAnchorCovers(false, index)
		if got := expire(t, &plan, a, index); !slices.Equal(got, all) {
			t.Fatalf("expired %v, want %v", got, all)
		}
	})
	t.Run("no coverage check", func(t *testing.T) {
		t.Parallel()
		a := mysqlLagArchive()
		plan := lagPlan(anchorUUID + ":1-100")
		if got := expire(t, &plan, a, a.index()); !slices.Equal(got, all) {
			t.Fatalf("expired %v, want %v", got, all)
		}
	})
}

// A MySQL dead branch's transactions are in no later anchor. Recovery never
// replays them, so once the archive records them as disowned they do not keep
// their file.
func TestRetentionExpiresDisownedTransactionsTheAnchorLacks(t *testing.T) {
	t.Parallel()
	a := &lagArchive{}
	a.addFile(errantUUID, 1, anchorUUID+":1-90,"+errantUUID+":1-3", noon.Add(-30*time.Minute))
	plan := lagPlan(anchorUUID + ":1-100")
	index := a.index()

	plan.Covers = NewAnchorCovers(false, index)
	if got := expire(t, &plan, a, index); len(got) != 0 {
		t.Fatalf("expired %v before the archive disowned the dead branch", got)
	}

	plan = lagPlan(anchorUUID + ":1-100")
	index.Segments[0].Fork = &ArchiveFork{GTIDSet: errantUUID + ":1-2"}
	index.Disowned = &ArchiveDisowned{GTIDSet: errantUUID + ":3"}
	plan.Covers = NewAnchorCovers(false, index)
	if got := expire(t, &plan, a, index); !slices.Equal(got, []string{"binlog.000001"}) {
		t.Fatalf("expired %v, want the dead branch's file", got)
	}
}

// A request carried from an earlier pass is held to the anchors too: the
// archiver is not asked to drop, and the pass does not delete, a file a
// retained backup's anchor lacks.
func TestCarryRequestKeepsBinlogsALaggingBackupNeeds(t *testing.T) {
	t.Parallel()
	a := mysqlLagArchive()
	plan := lagPlan(anchorUUID + ":1-100")
	// The archiver already dropped binlog.000001 and binlog.000003.
	index := &ArchiveIndex{Segments: []ArchiveSegment{{
		ServerUUID: anchorUUID, Binlogs: []string{"binlog.000002", "binlog.000004"},
	}}}
	plan.Covers = NewAnchorCovers(false, index)
	var previous RetentionRequest
	for _, name := range []string{"binlog.000001", "binlog.000002", "binlog.000003"} {
		previous.Add(anchorUUID, name)
	}

	if err := plan.CarryRequest(context.Background(), previous, a.files, index, a.lookup); err != nil {
		t.Fatal(err)
	}

	if got, want := plan.Request.Binlogs[anchorUUID], []string{"binlog.000002"}; !slices.Equal(got, want) {
		t.Errorf("carried %v, want %v", got, want)
	}
	want := []string{anchorUUID + "/binlog.000001", anchorUUID + "/binlog.000001.json"}
	if !slices.Equal(plan.DeleteBinlogKeys, want) {
		t.Errorf("deletes %v, want %v", plan.DeleteBinlogKeys, want)
	}
}

func TestPlanRetentionRecordsTheRetainedAnchors(t *testing.T) {
	t.Parallel()
	old := noon.Add(-30 * 24 * time.Hour)
	backups := []BackupEntry{
		{Prefix: "old/", Meta: BackupMetadata{StartedAt: old, CompletedAt: old, AnchorGTID: anchorUUID + ":1-10"}},
		{Prefix: "new/", Meta: BackupMetadata{StartedAt: noon, CompletedAt: noon, AnchorGTID: anchorUUID + ":1-100"}},
		{Prefix: "legacy/", Meta: BackupMetadata{StartedAt: noon, CompletedAt: noon.Add(time.Hour)}},
	}
	snapshots := []SnapshotEntry{
		{BackupName: "snap-old", StartedAt: old, CompletedAt: old, AnchorGTID: anchorUUID + ":1-20"},
		{BackupName: "snap", StartedAt: noon, CompletedAt: noon, AnchorGTID: anchorUUID + ":1-90"},
		{BackupName: "snap-cold", StartedAt: noon, CompletedAt: noon.Add(time.Hour)},
	}
	plan := PlanRetentionWithSnapshots(backups, snapshots, noon.Add(-7*24*time.Hour))
	want := []string{anchorUUID + ":1-100", anchorUUID + ":1-90"}
	if !slices.Equal(plan.Anchors, want) {
		t.Fatalf("anchors = %v, want the retained backups' known anchors %v", plan.Anchors, want)
	}
}
