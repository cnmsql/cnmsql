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
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cnmsql/cnmsql/pkg/management/mysql/objectstore"
)

// staleStore is an eventually consistent store without conditional writes
// (OpenStack Swift behind an S3 API): a read can be made to return the index
// as it was a number of writes ago.
type staleStore struct {
	*memStore
	history [][]byte
	// staleReads is how many index writes back the next index read goes; it
	// applies to one read.
	staleReads int
}

func (s *staleStore) PutJSON(ctx context.Context, bucket, key string, v any) error {
	if err := s.memStore.PutJSON(ctx, bucket, key, v); err != nil {
		return err
	}
	if strings.HasSuffix(key, objectstore.ArchiveIndexName) {
		s.history = append(s.history, s.objects[bucket+"/"+key])
	}
	return nil
}

func (s *staleStore) GetJSONIfExists(ctx context.Context, bucket, key string, v any) (bool, error) {
	back := s.staleReads
	if back == 0 || !strings.HasSuffix(key, objectstore.ArchiveIndexName) {
		return s.memStore.GetJSONIfExists(ctx, bucket, key, v)
	}
	s.staleReads = 0
	at := len(s.history) - 1 - back
	if at < 0 {
		return false, nil
	}
	return true, json.Unmarshal(s.history[at], v)
}

func threeFileArchive(t *testing.T) (dir string, scan Scanner, logs func(rotated int) []BinaryLog) {
	t.Helper()
	dir = t.TempDir()
	for _, name := range []string{"binlog.000001", "binlog.000002", "binlog.000003", "binlog.000004", "binlog.000005"} {
		writeBinlog(t, dir, name, name)
	}
	scan = staticScan(map[string]string{
		"binlog.000001": testUUID + ":1-3",
		"binlog.000002": testUUID + ":4-6",
		"binlog.000003": testUUID + ":7-9",
		"binlog.000004": testUUID + ":10-12",
	})
	logs = func(rotated int) []BinaryLog {
		var out []BinaryLog
		for i := 1; i <= rotated+1; i++ {
			out = append(out, BinaryLog{Name: "binlog.00000" + string(rune('0'+i))})
		}
		return MarkActive(out)
	}
	return dir, scan, logs
}

// The primary writes the index from its own copy (design 047), so a stale
// read of the stored index never drops a file a previous write added: the
// bytes and the manifest are in the store, and recovery only reads the index.
func TestStaleIndexReadDoesNotDropAFile(t *testing.T) {
	t.Parallel()
	dir, scan, logs := threeFileArchive(t)
	store := &staleStore{memStore: newMemStore()}
	a := newTestArchiver(t, store, dir, scan)
	if _, err := a.ArchivePending(context.Background(), logs(2)); err != nil {
		t.Fatal(err)
	}

	// Any read for binlog.000003 sees the index as it was before
	// binlog.000002 was added.
	store.staleReads = 1
	if _, err := a.ArchivePending(context.Background(), logs(3)); err != nil {
		t.Fatal(err)
	}

	// In sequence order: recovery replays a segment's files as listed.
	seg := readSegment(t, store.memStore, a)
	if want := []string{"binlog.000001", "binlog.000002", "binlog.000003"}; !slices.Equal(seg.Binlogs, want) {
		t.Errorf("index binlogs = %v, want %v", seg.Binlogs, want)
	}
	if want := testUUID + ":1-9"; seg.GTIDSet != want {
		t.Errorf("segment set = %q, want %q", seg.GTIDSet, want)
	}
}

// A process that loads a stale copy (a restart or a promotion right after a
// write) catches it up from its segment's status and manifests, even for files
// mysqld already purged.
func TestStaleLoadCatchesUpFromTheStatus(t *testing.T) {
	t.Parallel()
	dir, scan, logs := threeFileArchive(t)
	store := &staleStore{memStore: newMemStore()}
	if _, err := newTestArchiver(t, store, dir, scan).ArchivePending(context.Background(), logs(3)); err != nil {
		t.Fatal(err)
	}
	// Only the newest file is still on disk.
	purged := MarkActive([]BinaryLog{{Name: "binlog.000004"}, {Name: "binlog.000005"}})

	for back, name := range map[int]string{1: "a write behind", 3: "before the segment"} {
		store.staleReads = back
		a := newTestArchiver(t, store, dir, scan)
		if _, err := a.ArchivePending(context.Background(), purged); err != nil {
			t.Fatal(err)
		}
		seg := readSegment(t, store.memStore, a)
		want := []string{"binlog.000001", "binlog.000002", "binlog.000003", "binlog.000004"}
		if !slices.Equal(seg.Binlogs, want) || seg.GTIDSet != testUUID+":1-12" {
			t.Errorf("load %s: index binlogs = %v set = %q, want %v covering %s:1-12",
				name, seg.Binlogs, seg.GTIDSet, want, testUUID)
		}
	}
}

// Retention asks for a file to be dropped; the archiver drops it and does not
// bring it back, even after loading a copy that still lists it.
func TestRequestedFilesLeaveTheIndex(t *testing.T) {
	t.Parallel()
	dir, scan, logs := threeFileArchive(t)
	store := &staleStore{memStore: newMemStore()}
	a := newTestArchiver(t, store, dir, scan)
	ctx := context.Background()
	if _, err := a.ArchivePending(ctx, logs(3)); err != nil {
		t.Fatal(err)
	}

	request := objectstore.RetentionRequest{Binlogs: map[string][]string{testUUID: {"binlog.000001"}}}
	if err := store.PutJSON(ctx, "backups", objectstore.RetentionRequestKey(a.objectStore, "demo"), &request); err != nil {
		t.Fatal(err)
	}
	later := a.now().Add(indexRefresh)
	a.now = func() time.Time { return later }
	if _, err := a.ArchivePending(ctx, logs(4)); err != nil {
		t.Fatal(err)
	}
	want := []string{"binlog.000002", "binlog.000003", "binlog.000004"}
	if seg := readSegment(t, store.memStore, a); !slices.Equal(seg.Binlogs, want) {
		t.Fatalf("index binlogs = %v, want %v", seg.Binlogs, want)
	}

	// Retention deletes the file now the index no longer lists it. A process
	// that loads a stale copy listing it again drops it on its first write.
	keys, err := objectstore.BuildBinlogKeys(a.objectStore, "demo", testUUID, "binlog.000001")
	if err != nil {
		t.Fatal(err)
	}
	delete(store.objects, "backups/"+keys.BinlogKey)
	delete(store.objects, "backups/"+keys.ManifestKey)
	store.staleReads = 1
	b := newTestArchiver(t, store, dir, scan)
	writeBinlog(t, dir, "binlog.000006", "binlog.000006")
	if _, err := b.ArchivePending(ctx, append(logs(5)[:5:5], BinaryLog{Name: "binlog.000006"})); err != nil {
		t.Fatal(err)
	}
	seg := readSegment(t, store.memStore, b)
	if slices.Contains(seg.Binlogs, "binlog.000001") {
		t.Fatalf("index binlogs = %v, the requested file came back", seg.Binlogs)
	}
}

// The check that follows every archive pass writes from the primary's copy
// too, so a stale read around it changes nothing.
func TestArchiveCheckKeepsEveryFile(t *testing.T) {
	t.Parallel()
	dir, scan, logs := threeFileArchive(t)
	store := &staleStore{memStore: newMemStore()}
	src := &executedSource{executed: testUUID + ":1-9"}
	a := newForkArchiver(t, store, dir, scan, src.source)
	ctx := context.Background()
	if _, err := a.ArchivePending(ctx, logs(2)); err != nil {
		t.Fatal(err)
	}

	store.staleReads = 1
	if _, err := a.CheckArchive(ctx, time.Unix(1700000100, 0).UTC()); err != nil {
		t.Fatal(err)
	}
	if seg := readSegment(t, store.memStore, a); len(seg.Binlogs) != 2 || seg.GTIDSet != testUUID+":1-6" {
		t.Fatalf("after a stale check: binlogs = %v set = %q, want both files", seg.Binlogs, seg.GTIDSet)
	}
}
