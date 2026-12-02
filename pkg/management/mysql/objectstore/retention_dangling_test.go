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
	"slices"
	"testing"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
)

// danglingFake is the set of manifest keys that exist.
type danglingFake struct {
	manifests map[string]bool
}

func (d *danglingFake) Exists(_ context.Context, _, key string) (bool, error) {
	return d.manifests[key], nil
}

func danglingFixture(
	t *testing.T, listed []string, existing ...string,
) (*danglingFake, mysqlv1alpha1.S3ObjectStore, *ArchiveIndex, []BinlogKeys) {
	t.Helper()
	store := mysqlv1alpha1.S3ObjectStore{Bucket: "backups", Path: "cnmsql"}
	fake := &danglingFake{manifests: map[string]bool{}}
	idx := &ArchiveIndex{ClusterName: "demo", Segments: []ArchiveSegment{{
		ServerUUID: "uuid-a", Binlogs: listed, GTIDSet: "uuid-a:1-50",
	}}}
	entries := make([]BinlogKeys, 0, len(existing))
	for _, name := range existing {
		keys, err := BuildBinlogKeys(store, "demo", "uuid-a", name)
		if err != nil {
			t.Fatal(err)
		}
		fake.manifests[keys.ManifestKey] = true
		entries = append(entries, keys)
	}
	return fake, store, idx, entries
}

// An index loaded from a copy older than a retention request lists files that
// are gone. A recovery that planned them would fail on the download, so
// retention asks the archiver to drop them.
func TestRequestDanglingIndexEntriesNamesEntriesWhoseFilesAreGone(t *testing.T) {
	t.Parallel()
	fake, store, idx, entries := danglingFixture(t,
		[]string{"binlog.000001", "binlog.000002", "binlog.000003"}, "binlog.000003")
	var request RetentionRequest
	n, err := RequestDanglingIndexEntries(context.Background(), fake, store, "demo", entries, idx, &request)
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Errorf("requested = %d, want 2", n)
	}
	if want := []string{"binlog.000001", "binlog.000002"}; !slices.Equal(request.Binlogs["uuid-a"], want) {
		t.Errorf("request = %v, want %v", request.Binlogs, want)
	}
}

// A file archived after the manifests were listed is in the index and not in
// the listing. Its manifest exists, so it stays.
func TestRequestDanglingIndexEntriesKeepsAFileArchivedSinceTheListing(t *testing.T) {
	t.Parallel()
	fake, store, idx, entries := danglingFixture(t,
		[]string{"binlog.000001", "binlog.000002"}, "binlog.000001", "binlog.000002")
	var request RetentionRequest
	n, err := RequestDanglingIndexEntries(context.Background(), fake, store, "demo", entries[:1], idx, &request)
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 || !request.Empty() {
		t.Errorf("requested %d: %v, a file with a manifest was named", n, request.Binlogs)
	}
}
