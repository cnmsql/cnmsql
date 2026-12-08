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

package binlog

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/cnmsql/cnmsql/pkg/management/mysql/objectstore"
)

// putSegmentFiles stands in for another segment's archiver (a draining former
// MariaDB primary): it ships manifests and the segment status, never the index.
func putSegmentFiles(t *testing.T, store Store, uuid string, files map[string]string, last string) {
	t.Helper()
	ctx := context.Background()
	for name, gtids := range files {
		keys, err := objectstore.BuildBinlogKeys(testObjectStore, "demo", uuid, name)
		if err != nil {
			t.Fatal(err)
		}
		meta := objectstore.BinlogMetadata{ServerUUID: uuid, BinlogName: name, GTIDSet: gtids}
		if err := store.PutJSON(ctx, testObjectStore.Bucket, keys.ManifestKey, &meta); err != nil {
			t.Fatal(err)
		}
	}
	status := objectstore.ArchiveStatus{ClusterName: "demo", ServerUUID: uuid, LastArchivedBinlog: last}
	if err := store.PutJSON(ctx, testObjectStore.Bucket,
		objectstore.ArchiveStatusKey(testObjectStore, "demo", uuid), &status); err != nil {
		t.Fatal(err)
	}
}

// The files another segment archived without writing the index reach it
// through the primary's catch-up from that segment's status.
func TestPrimaryFoldsAnotherSegmentsFiles(t *testing.T) {
	t.Parallel()
	store := newMemStore()
	seedIndex(t, store, objectstore.ArchiveIndex{Segments: []objectstore.ArchiveSegment{oldSegment(otherUUID + ":1-219")}})
	src := &executedSource{executed: otherUUID + ":1-300," + testUUID + ":1-5"}
	a, _ := archiveOne(t, store, src.source)

	putSegmentFiles(t, store, "old-identity", map[string]string{
		"binlog.000008": otherUUID + ":220-250",
		"binlog.000009": otherUUID + ":251-300",
	}, "binlog.000009")
	later := a.now().Add(indexRefresh)
	a.now = func() time.Time { return later }
	if _, err := a.CheckForks(context.Background()); err != nil {
		t.Fatal(err)
	}

	idx := readIndex(t, store)
	seg := segmentByUUID(t, idx, "old-identity")
	if want := []string{"binlog.000007", "binlog.000008", "binlog.000009"}; !slices.Equal(seg.Binlogs, want) {
		t.Fatalf("segment lists %v, want %v", seg.Binlogs, want)
	}
	if want := otherUUID + ":1-300"; !sameGTIDSet(t, seg.GTIDSet, want) {
		t.Errorf("segment holds %q, want %q", seg.GTIDSet, want)
	}
	if want := otherUUID + ":1-300," + testUUID + ":1-5"; !sameGTIDSet(t, idx.CoveredGTIDSet, want) {
		t.Errorf("covered = %q, want %q", idx.CoveredGTIDSet, want)
	}
}

// A file the status covers but no manifest names was left out (archiveCovers)
// and stays out.
func TestCatchUpSkipsFilesWithoutAManifest(t *testing.T) {
	t.Parallel()
	store := newMemStore()
	seedIndex(t, store, objectstore.ArchiveIndex{Segments: []objectstore.ArchiveSegment{oldSegment(otherUUID + ":1-219")}})
	putSegmentFiles(t, store, "old-identity", map[string]string{"binlog.000009": otherUUID + ":251-300"}, "binlog.000009")
	src := &executedSource{executed: otherUUID + ":1-300," + testUUID + ":1-5"}

	archiveOne(t, store, src.source)

	seg := segmentByUUID(t, readIndex(t, store), "old-identity")
	if want := []string{"binlog.000007", "binlog.000009"}; !slices.Equal(seg.Binlogs, want) {
		t.Fatalf("segment lists %v, want %v", seg.Binlogs, want)
	}
}

// The dead-branch record the operator posts reaches the index's Disowned set,
// which only grows.
func TestDisownedRecordReachesTheIndex(t *testing.T) {
	t.Parallel()
	store := newMemStore()
	seedIndex(t, store, objectstore.ArchiveIndex{
		Segments: []objectstore.ArchiveSegment{oldSegment(otherUUID + ":1-200")},
		Disowned: &objectstore.ArchiveDisowned{GTIDSet: otherUUID + ":500"},
	})
	record := objectstore.ArchiveDisowned{GTIDSet: otherUUID + ":600-610"}
	if err := store.PutJSON(context.Background(), testObjectStore.Bucket,
		objectstore.DisownedRecordKey(testObjectStore, "demo"), &record); err != nil {
		t.Fatal(err)
	}
	src := &executedSource{executed: otherUUID + ":1-200," + testUUID + ":1-5"}

	archiveOne(t, store, src.source)

	idx := readIndex(t, store)
	if want := otherUUID + ":500:600-610"; idx.Disowned == nil || !sameGTIDSet(t, idx.Disowned.GTIDSet, want) {
		t.Fatalf("disowned = %+v, want %s", idx.Disowned, want)
	}
}

// A drain ships its files and status, and leaves the index to the primary.
func TestDrainDoesNotWriteTheIndex(t *testing.T) {
	t.Parallel()
	store := newMemStore()
	seedIndex(t, store, objectstore.ArchiveIndex{Segments: []objectstore.ArchiveSegment{oldSegment(otherUUID + ":1-200")}})
	before := readIndex(t, store)
	dir := t.TempDir()
	writeBinlog(t, dir, "binlog.000001", "one")
	writeBinlog(t, dir, "binlog.000002", "active")
	a := newTestArchiver(t, store, dir, staticScan(map[string]string{"binlog.000001": testUUID + ":1-5"}))
	allow := func(string, ScanResult) (bool, error) { return true, nil }

	logs := MarkActive([]BinaryLog{{Name: "binlog.000001"}, {Name: "binlog.000002"}})
	res, err := a.DrainPending(context.Background(), logs, allow)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(res.Archived, []string{"binlog.000001"}) {
		t.Fatalf("drained %v, want binlog.000001", res.Archived)
	}
	if got := readIndex(t, store); len(got.Segments) != len(before.Segments) {
		t.Fatalf("the drain wrote the index: %+v", got.Segments)
	}
	var status objectstore.ArchiveStatus
	if err := store.GetJSON(context.Background(), testObjectStore.Bucket,
		objectstore.ArchiveStatusKey(testObjectStore, "demo", testUUID), &status); err != nil {
		t.Fatal(err)
	}
	if status.LastArchivedBinlog != "binlog.000001" {
		t.Fatalf("status = %+v, want binlog.000001 archived", status)
	}
}

// A failed index write leaves the primary's copy as it was, and the next pass
// writes the same change.
func TestFailedIndexWriteIsRetried(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	writeBinlog(t, dir, "binlog.000001", "one")
	writeBinlog(t, dir, "binlog.000002", "active")
	mem := newMemStore()
	store := &crashStore{memStore: mem, failPutSub: objectstore.ArchiveIndexName}
	a := newTestArchiver(t, store, dir, staticScan(map[string]string{"binlog.000001": testUUID + ":1-5"}))
	logs := MarkActive([]BinaryLog{{Name: "binlog.000001"}, {Name: "binlog.000002"}})

	if _, err := a.ArchivePending(context.Background(), logs); err == nil {
		t.Fatal("expected the failed index write to surface")
	}
	if a.index.Lists(testUUID, "binlog.000001") {
		t.Fatal("the primary's copy took a change its write lost")
	}
	if _, err := a.ArchivePending(context.Background(), logs); err != nil {
		t.Fatal(err)
	}
	if seg := readSegment(t, mem, a); !slices.Equal(seg.Binlogs, []string{"binlog.000001"}) {
		t.Fatalf("index lists %v, want binlog.000001", seg.Binlogs)
	}
}

// A copy loaded before a former primary's first index write lacks its segment
// entirely. The listing of the archive's directories still finds it.
func TestLoadFindsASegmentTheIndexLacks(t *testing.T) {
	t.Parallel()
	store := newMemStore()
	seedIndex(t, store, objectstore.ArchiveIndex{})
	putSegmentFiles(t, store, "old-identity", map[string]string{
		"binlog.000007": otherUUID + ":1-200",
		"binlog.000008": otherUUID + ":201-219",
	}, "binlog.000008")
	src := &executedSource{executed: otherUUID + ":1-219," + testUUID + ":1-5"}

	archiveOne(t, store, src.source)

	seg := segmentByUUID(t, readIndex(t, store), "old-identity")
	if want := []string{"binlog.000007", "binlog.000008"}; !slices.Equal(seg.Binlogs, want) {
		t.Fatalf("segment lists %v, want %v", seg.Binlogs, want)
	}
	if want := otherUUID + ":1-219"; !sameGTIDSet(t, seg.GTIDSet, want) {
		t.Errorf("segment holds %q, want %q", seg.GTIDSet, want)
	}
}

// A segment whose files retention all deleted keeps its status object, and
// stays out of the index. So does a status another cluster wrote.
func TestDiscoveredSegmentsWithoutFilesStayOut(t *testing.T) {
	t.Parallel()
	store := newMemStore()
	seedIndex(t, store, objectstore.ArchiveIndex{})
	putSegmentFiles(t, store, "expired", nil, "binlog.000042")
	putSegmentFiles(t, store, "foreign", map[string]string{"binlog.000001": otherUUID + ":1-3"}, "binlog.000001")
	status := objectstore.ArchiveStatus{ClusterName: "other", ServerUUID: "foreign", LastArchivedBinlog: "binlog.000001"}
	if err := store.PutJSON(context.Background(), testObjectStore.Bucket,
		objectstore.ArchiveStatusKey(testObjectStore, "demo", "foreign"), &status); err != nil {
		t.Fatal(err)
	}
	src := &executedSource{executed: testUUID + ":1-5"}

	archiveOne(t, store, src.source)

	idx := readIndex(t, store)
	for _, uuid := range []string{"expired", "foreign"} {
		if _, ok := idx.Segment(uuid); ok {
			t.Errorf("segment %s entered the index: %+v", uuid, idx.Segments)
		}
	}
}

// A segment that appears after the primary loaded the index is found on the
// next refresh.
func TestRefreshFindsANewSegment(t *testing.T) {
	t.Parallel()
	store := newMemStore()
	seedIndex(t, store, objectstore.ArchiveIndex{})
	src := &executedSource{executed: otherUUID + ":1-50," + testUUID + ":1-5"}
	a, _ := archiveOne(t, store, src.source)

	putSegmentFiles(t, store, "late", map[string]string{"binlog.000003": otherUUID + ":1-50"}, "binlog.000003")
	later := a.now().Add(indexRefresh)
	a.now = func() time.Time { return later }
	if _, err := a.CheckForks(context.Background()); err != nil {
		t.Fatal(err)
	}

	seg := segmentByUUID(t, readIndex(t, store), "late")
	if !slices.Equal(seg.Binlogs, []string{"binlog.000003"}) {
		t.Fatalf("segment lists %v, want binlog.000003", seg.Binlogs)
	}
}
