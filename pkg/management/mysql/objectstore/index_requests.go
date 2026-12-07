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
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/replication"
)

// The primary's archiver is the only writer of the archive index (design 047).
// The operator asks it for changes through objects it alone writes, next to
// the index, and the archiver applies them on its next write.
const (
	// RetentionRequestName is the object retention writes to ask the archiver
	// to drop index entries.
	RetentionRequestName = "_retention.json"
	// DisownedRecordName is the object the dead-branch judge writes the
	// disowned transactions of dead-branch base backups to.
	DisownedRecordName = "_disowned.json"
)

// RetentionRequestKey returns the object key of the cluster's retention request.
func RetentionRequestKey(store mysqlv1alpha1.S3ObjectStore, clusterName string) string {
	return BinlogPrefix(store, clusterName) + RetentionRequestName
}

// DisownedRecordKey returns the object key of the cluster's dead-branch record.
func DisownedRecordKey(store mysqlv1alpha1.S3ObjectStore, clusterName string) string {
	return BinlogPrefix(store, clusterName) + DisownedRecordName
}

// RetentionRequest names the archived files retention wants out of the index.
// Retention rebuilds it from scratch on every pass, so a write it loses or a
// stale copy the archiver reads only delays a drop.
type RetentionRequest struct {
	// RequestedAt is when retention wrote the request.
	RequestedAt time.Time `json:"requestedAt"`
	// Binlogs maps a segment's server UUID to the file basenames to drop.
	Binlogs map[string][]string `json:"binlogs,omitempty"`
	// Dangling names the files of Binlogs requested because their manifest is
	// gone, not because they expired. The archiver that wrote such a file and
	// still has it ships it again instead of retiring it, and retention never
	// carries one into its next request: the next pass finds it dangling again
	// or not at all. A request without the field (written before it existed)
	// names expired files only.
	Dangling map[string][]string `json:"dangling,omitempty"`
}

// Names reports whether the request names a file of a segment.
func (r RetentionRequest) Names(serverUUID, name string) bool {
	return slices.Contains(r.Binlogs[serverUUID], name)
}

// IsDangling reports whether the request names a file because its manifest
// is gone.
func (r RetentionRequest) IsDangling(serverUUID, name string) bool {
	return slices.Contains(r.Dangling[serverUUID], name)
}

// AddDangling names one file of a segment whose manifest is gone, once.
func (r *RetentionRequest) AddDangling(serverUUID, name string) {
	r.Add(serverUUID, name)
	if r.Dangling == nil {
		r.Dangling = map[string][]string{}
	}
	if !slices.Contains(r.Dangling[serverUUID], name) {
		r.Dangling[serverUUID] = append(r.Dangling[serverUUID], name)
	}
}

// Empty reports whether the request names no file.
func (r RetentionRequest) Empty() bool {
	for _, names := range r.Binlogs {
		if len(names) > 0 {
			return false
		}
	}
	return true
}

// Add names one file of a segment, once.
func (r *RetentionRequest) Add(serverUUID, name string) {
	if r.Binlogs == nil {
		r.Binlogs = map[string][]string{}
	}
	if !slices.Contains(r.Binlogs[serverUUID], name) {
		r.Binlogs[serverUUID] = append(r.Binlogs[serverUUID], name)
	}
}

// Apply drops the requested files from the index; a segment left with no file
// goes, taking its fork record with it. It reports whether anything changed.
func (r RetentionRequest) Apply(index *ArchiveIndex) bool {
	if r.Empty() {
		return false
	}
	changed := false
	kept := index.Segments[:0]
	for _, seg := range index.Segments {
		drop := r.Binlogs[seg.ServerUUID]
		if len(drop) > 0 {
			before := len(seg.Binlogs)
			seg.Binlogs = slices.DeleteFunc(slices.Clone(seg.Binlogs), func(name string) bool {
				return slices.Contains(drop, name)
			})
			if len(seg.Binlogs) != before {
				changed = true
			}
			if len(seg.Binlogs) == 0 {
				continue
			}
		}
		kept = append(kept, seg)
	}
	index.Segments = kept
	return changed
}

// Clone returns a deep copy of the index.
func (idx *ArchiveIndex) Clone() (*ArchiveIndex, error) {
	data, err := json.Marshal(idx)
	if err != nil {
		return nil, fmt.Errorf("copying archive index: %w", err)
	}
	var out ArchiveIndex
	if err := json.Unmarshal(data, &out); err != nil {
		return nil, fmt.Errorf("copying archive index: %w", err)
	}
	return &out, nil
}

// Lists reports whether the index lists the file name in segment serverUUID.
func (idx *ArchiveIndex) Lists(serverUUID, name string) bool {
	seg, ok := idx.Segment(serverUUID)
	return ok && slices.Contains(seg.Binlogs, name)
}

// MergeDisowned folds from into into, union only, and reports whether into
// grew. into must not be nil.
func MergeDisowned(into *ArchiveDisowned, from *ArchiveDisowned) (bool, error) {
	if from == nil {
		return false, nil
	}
	grew := false
	if from.GTIDSet != "" {
		held, err := replication.GTIDContains(into.GTIDSet, from.GTIDSet)
		if err != nil {
			return false, fmt.Errorf("comparing disowned gtid sets: %w", err)
		}
		if !held {
			union, err := replication.UnionGTIDStrings(into.GTIDSet, from.GTIDSet)
			if err != nil {
				return false, fmt.Errorf("merging disowned gtid sets: %w", err)
			}
			into.GTIDSet, grew = union, true
		}
	}
	for _, r := range from.Ranges {
		if into.AddRange(r) {
			grew = true
		}
	}
	return grew, nil
}

// Lister lists the objects under a prefix (see Client.ListObjects).
type Lister interface {
	ListObjects(ctx context.Context, bucket, prefix string, recursive bool) ([]ObjectInfo, error)
}

// ListSegments returns the server UUIDs that have a directory in the cluster's
// binlog archive. It is one delimiter listing, which names the directories and
// none of the files in them.
func ListSegments(
	ctx context.Context, lister Lister, store mysqlv1alpha1.S3ObjectStore, clusterName string,
) ([]string, error) {
	prefix := BinlogPrefix(store, clusterName)
	objects, err := lister.ListObjects(ctx, store.Bucket, prefix, false)
	if err != nil {
		return nil, err
	}
	var uuids []string
	for _, object := range objects {
		dir, ok := strings.CutSuffix(strings.TrimPrefix(object.Key, prefix), "/")
		if ok && dir != "" && !strings.Contains(dir, "/") {
			uuids = append(uuids, dir)
		}
	}
	return uuids, nil
}

// JSONReader reads one JSON object, reporting false when it is not there.
type JSONReader interface {
	GetJSONIfExists(ctx context.Context, bucket, key string, v any) (bool, error)
}

// ReadArchiveIndex reads a cluster's archive index with the dead-branch record
// merged into its Disowned set, and reports false when there is no index.
//
// The archiver merges the record on its next write, but a reader may run while
// no archiver does (a restore from a dead cluster), so readers that judge
// recovery points merge it themselves.
func ReadArchiveIndex(
	ctx context.Context, reader JSONReader, store mysqlv1alpha1.S3ObjectStore, clusterName string,
) (*ArchiveIndex, bool, error) {
	key := ArchiveIndexKey(store, clusterName)
	var index ArchiveIndex
	exists, err := reader.GetJSONIfExists(ctx, store.Bucket, key, &index)
	if err != nil {
		return nil, false, fmt.Errorf("reading archive index %q: %w", key, err)
	}
	if !exists {
		return nil, false, nil
	}
	var record ArchiveDisowned
	recordKey := DisownedRecordKey(store, clusterName)
	found, err := reader.GetJSONIfExists(ctx, store.Bucket, recordKey, &record)
	if err != nil {
		return nil, false, fmt.Errorf("reading dead-branch record %q: %w", recordKey, err)
	}
	if found && (record.GTIDSet != "" || len(record.Ranges) > 0) {
		if index.Disowned == nil {
			index.Disowned = &ArchiveDisowned{}
		}
		if _, err := MergeDisowned(index.Disowned, &record); err != nil {
			return nil, false, err
		}
	}
	return &index, true, nil
}
