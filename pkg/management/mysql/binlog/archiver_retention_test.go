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
	"testing"
	"time"

	"github.com/cnmsql/cnmsql/pkg/management/mysql/objectstore"
)

// retentionFixture is a primary that archived binlog.000001 and
// binlog.000002, with binlog.000003 active, all still on its disk.
type retentionFixture struct {
	t     *testing.T
	store *memStore
	a     *Archiver
	logs  []BinaryLog
	now   time.Time
}

func newRetentionFixture(t *testing.T) *retentionFixture {
	t.Helper()
	store := newMemStore()
	dir := t.TempDir()
	writeBinlog(t, dir, "binlog.000001", "one")
	writeBinlog(t, dir, "binlog.000002", "two")
	writeBinlog(t, dir, "binlog.000003", "active")
	src := &executedSource{executed: testUUID + ":1-9"}
	a := newForkArchiver(t, store, dir, staticScan(map[string]string{
		"binlog.000001": testUUID + ":1-5",
		"binlog.000002": testUUID + ":6-9",
	}), src.source)
	f := &retentionFixture{
		t: t, store: store, a: a, now: time.Now(),
		logs: MarkActive([]BinaryLog{{Name: "binlog.000001"}, {Name: "binlog.000002"}, {Name: "binlog.000003"}}),
	}
	a.now = func() time.Time { return f.now }
	f.archive()
	if !f.listed("binlog.000001") || !f.listed("binlog.000002") {
		t.Fatalf("setup: index does not list both files")
	}
	return f
}

// request posts a retention request, as the operator does.
func (f *retentionFixture) request(request objectstore.RetentionRequest) {
	f.t.Helper()
	if err := f.store.PutJSON(context.Background(), testObjectStore.Bucket,
		objectstore.RetentionRequestKey(testObjectStore, "demo"), &request); err != nil {
		f.t.Fatal(err)
	}
}

// pass runs what the loop runs past a refresh: a check, then an archive pass.
func (f *retentionFixture) pass() {
	f.t.Helper()
	f.now = f.now.Add(2 * indexRefresh)
	if _, err := f.a.CheckForks(context.Background()); err != nil {
		f.t.Fatal(err)
	}
	f.archive()
}

func (f *retentionFixture) archive() {
	f.t.Helper()
	if _, err := f.a.ArchivePending(context.Background(), f.logs); err != nil {
		f.t.Fatal(err)
	}
}

func (f *retentionFixture) listed(name string) bool {
	f.t.Helper()
	index := readIndex(f.t, f.store)
	return index.Lists(testUUID, name)
}

func (f *retentionFixture) keys(name string) objectstore.BinlogKeys {
	f.t.Helper()
	keys, err := objectstore.BuildBinlogKeys(testObjectStore, "demo", testUUID, name)
	if err != nil {
		f.t.Fatal(err)
	}
	return keys
}

func (f *retentionFixture) stored(key string) bool {
	_, ok := f.store.objects[testObjectStore.Bucket+"/"+key]
	return ok
}

func (f *retentionFixture) remove(name string) {
	keys := f.keys(name)
	delete(f.store.objects, testObjectStore.Bucket+"/"+keys.BinlogKey)
	delete(f.store.objects, testObjectStore.Bucket+"/"+keys.ManifestKey)
}

func (f *retentionFixture) lastArchived() string {
	f.t.Helper()
	var status objectstore.ArchiveStatus
	if _, err := f.store.GetJSONIfExists(context.Background(), testObjectStore.Bucket,
		objectstore.ArchiveStatusKey(testObjectStore, "demo", testUUID), &status); err != nil {
		f.t.Fatal(err)
	}
	return status.LastArchivedBinlog
}

// An expired file retention asked to drop leaves the index for good while
// mysqld keeps it on disk: put back, it would only be listed in the moments
// between two writes, and retention, which deletes a file the index does not
// list, would delete it in one of them and leave the entry dangling.
func TestRetiredFileStaysOutOfTheIndex(t *testing.T) {
	t.Parallel()
	f := newRetentionFixture(t)
	f.request(objectstore.RetentionRequest{Binlogs: map[string][]string{testUUID: {"binlog.000001"}}})

	for range 3 {
		f.pass()
		if f.listed("binlog.000001") {
			t.Fatal("the index lists a file retention asked to drop")
		}
		if !f.listed("binlog.000002") {
			t.Fatal("the index lost a file retention did not ask to drop")
		}
	}

	// Retention deletes the file and withdraws the request.
	f.remove("binlog.000001")
	f.request(objectstore.RetentionRequest{})
	for range 2 {
		f.pass()
	}
	if f.listed("binlog.000001") {
		t.Fatal("the index lists a file retention deleted")
	}
	if f.stored(f.keys("binlog.000001").ManifestKey) {
		t.Fatal("an expired file was shipped again")
	}
	if got := f.lastArchived(); got != "binlog.000002" {
		t.Fatalf("status names %q as the last archived file, want binlog.000002", got)
	}
}

// A file of this segment whose manifest is gone is shipped again, kept out of
// the index while retention names it as dangling, and listed again once
// retention, finding the manifest back, withdraws it.
func TestDanglingOwnFileIsShippedAgain(t *testing.T) {
	t.Parallel()
	f := newRetentionFixture(t)
	f.remove("binlog.000001")
	var request objectstore.RetentionRequest
	request.AddDangling(testUUID, "binlog.000001")
	f.request(request)

	f.pass()
	if !f.stored(f.keys("binlog.000001").ManifestKey) || !f.stored(f.keys("binlog.000001").BinlogKey) {
		t.Fatal("a file whose manifest is gone was not shipped again")
	}
	if f.listed("binlog.000001") {
		t.Fatal("the index lists a file the request still names")
	}
	if got := f.lastArchived(); got != "binlog.000002" {
		t.Fatalf("shipping an older file again moved the status back to %q", got)
	}

	f.request(objectstore.RetentionRequest{})
	f.pass()
	if !f.listed("binlog.000001") {
		t.Fatal("the index does not list the file shipped again once retention withdrew it")
	}
}
