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
	"github.com/cnmsql/cnmsql/pkg/engine"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/replication"
)

// AnchorCovers reports whether a base backup's anchor already holds every
// transaction of an archived file, given the file manifest's GTID set.
// Recovery from that backup never replays such a file.
type AnchorCovers func(anchor, fileGTIDs string) (bool, error)

// NewAnchorCovers returns the AnchorCovers of a cluster's flavor.
//
// On MySQL the anchor is a GTID set, and must contain the file's. The
// transactions the archive records as disowned (index fork records and the
// index-wide record) are left out of the file's set first: they sit on a dead
// branch that no later anchor holds and recovery never replays, and counting
// them would keep their file forever.
//
// On MariaDB the anchor and the file's set are positions (the highest
// sequence per domain), and the anchor must have reached the file's sequence
// in every domain the file holds. A dead branch's sequences are reached by
// the surviving timeline in time, so nothing is left out.
func NewAnchorCovers(mariadb bool, index *ArchiveIndex) AnchorCovers {
	if mariadb {
		return engine.MustForFlavor(engine.FlavorMariaDB).GTID().Contains
	}
	disowned := mysqlDisowned(index)
	return func(anchor, fileGTIDs string) (bool, error) {
		needed := fileGTIDs
		if disowned != "" {
			rest, err := replication.DifferenceGTIDStrings(fileGTIDs, disowned)
			if err != nil {
				return false, err
			}
			needed = rest
		}
		return replication.GTIDContains(anchor, needed)
	}
}

// mysqlDisowned is every MySQL transaction the index records as disowned, ""
// when there is none or the record does not parse (which only keeps more).
func mysqlDisowned(index *ArchiveIndex) string {
	if index == nil {
		return ""
	}
	var sets []string
	if index.Disowned != nil && index.Disowned.GTIDSet != "" {
		sets = append(sets, index.Disowned.GTIDSet)
	}
	for _, seg := range index.Segments {
		if seg.Fork != nil && seg.Fork.GTIDSet != "" {
			sets = append(sets, seg.Fork.GTIDSet)
		}
	}
	if len(sets) == 0 {
		return ""
	}
	all, err := replication.UnionGTIDStrings(sets...)
	if err != nil {
		return ""
	}
	return all
}

// AnchorsHold reports whether every retained base backup whose anchor is known
// already holds an archived file's transactions, so that expiring the file
// leaves each of them able to recover. A backup taken on a lagging replica
// anchors before it started, and the files in between end before the horizon
// yet hold transactions its data lacks.
//
// What cannot be compared does not keep the file: a backup whose anchor is
// unknown (a legacy manifest, a cold snapshot completed without one) or does
// not parse, a file whose manifest records no GTIDs, and a plan with no
// Covers. The file is then judged by the horizon alone, as before anchors
// counted, so expiry never stalls on them.
func (plan *RetentionPlan) AnchorsHold(meta BinlogMetadata) bool {
	if plan.Covers == nil || meta.GTIDSet == "" {
		return true
	}
	for _, anchor := range plan.Anchors {
		held, err := plan.Covers(anchor, meta.GTIDSet)
		if err == nil && !held {
			return false
		}
	}
	return true
}
