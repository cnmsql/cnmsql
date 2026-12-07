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
	"maps"
	"slices"
	"testing"
	"time"
)

const carryUUID = "3e11fa47-71ca-11e1-9e33-c80aa9429562"

// carryArchive is an archive whose files' last events are given by name; a
// file absent from it has no manifest.
type carryArchive map[string]time.Time

func (c carryArchive) files() []ArchivedBinlog {
	out := make([]ArchivedBinlog, 0, len(c))
	for _, name := range slices.Sorted(maps.Keys(c)) {
		key := "binlogs/" + carryUUID + "/" + name
		out = append(out, ArchivedBinlog{
			Keys:       BinlogKeys{BinlogKey: key, ManifestKey: key + ".json"},
			ServerUUID: carryUUID,
			Name:       name,
		})
	}
	return out
}

func (c carryArchive) lookup(_ context.Context, keys BinlogKeys) (BinlogMetadata, bool, error) {
	for name, last := range c {
		if keys.ManifestKey == "binlogs/"+carryUUID+"/"+name+".json" {
			return BinlogMetadata{BinlogName: name, LastEventTime: last}, true, nil
		}
	}
	return BinlogMetadata{}, false, nil
}

func TestCarryRequestOnlyCarriesFilesStillExpired(t *testing.T) {
	t.Parallel()
	retained := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	old, recent := retained.Add(-time.Hour), retained.Add(time.Hour)
	archive := carryArchive{
		"binlog.000001": old,    // expired, the index still lists it
		"binlog.000002": old,    // expired, the index dropped it
		"binlog.000003": recent, // shipped again after it was found dangling
		"binlog.000004": recent, // requested by mistake, the index dropped it
	}
	index := &ArchiveIndex{Segments: []ArchiveSegment{{
		ServerUUID: carryUUID, Binlogs: []string{"binlog.000001", "binlog.000005"},
	}}}
	var previous RetentionRequest
	for _, name := range []string{"binlog.000001", "binlog.000002", "binlog.000004"} {
		previous.Add(carryUUID, name)
	}
	previous.AddDangling(carryUUID, "binlog.000003")
	previous.AddDangling(carryUUID, "binlog.000005") // manifest still gone

	plan := RetentionPlan{Retained: retained}
	if err := plan.CarryRequest(context.Background(), previous, archive.files(), index, archive.lookup); err != nil {
		t.Fatal(err)
	}

	if got, want := plan.Request.Binlogs[carryUUID], []string{"binlog.000001"}; !slices.Equal(got, want) {
		t.Errorf("carried %v, want %v", got, want)
	}
	if len(plan.Request.Dangling) != 0 {
		t.Errorf("carried dangling entries %v; the next pass finds them again", plan.Request.Dangling)
	}
	want := []string{"binlogs/" + carryUUID + "/binlog.000002", "binlogs/" + carryUUID + "/binlog.000002.json"}
	if !slices.Equal(plan.DeleteBinlogKeys, want) {
		t.Errorf("deletes %v, want %v", plan.DeleteBinlogKeys, want)
	}
}

// With no base backup retained, nothing says a file is expired: nothing is
// carried or deleted.
func TestCarryRequestWithoutARetainedBackupDeletesNothing(t *testing.T) {
	t.Parallel()
	archive := carryArchive{"binlog.000001": time.Now().Add(-time.Hour)}
	var previous RetentionRequest
	previous.Add(carryUUID, "binlog.000001")
	plan := RetentionPlan{}
	err := plan.CarryRequest(context.Background(), previous, archive.files(), &ArchiveIndex{}, archive.lookup)
	if err != nil {
		t.Fatal(err)
	}
	if !plan.Request.Empty() || len(plan.DeleteBinlogKeys) != 0 {
		t.Fatalf("plan = %+v", plan)
	}
}

func TestPlanRetentionAlwaysRecordsTheRetainedStart(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	plan := PlanRetention([]BackupEntry{{Prefix: "a/", Meta: BackupMetadata{
		StartedAt: start, CompletedAt: start.Add(time.Minute),
	}}}, start.Add(-24*time.Hour))
	if !plan.Horizon.IsZero() {
		t.Fatalf("horizon = %v with nothing expired", plan.Horizon)
	}
	if !plan.Retained.Equal(start) {
		t.Fatalf("retained = %v, want %v", plan.Retained, start)
	}
}
