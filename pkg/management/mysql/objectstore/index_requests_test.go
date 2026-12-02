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
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
)

// GetJSONIfExists reads with one GET and no precondition. A HEAD followed by a
// GET carrying If-Match fails with 412 on a store that serves two versions of
// a freshly overwritten object at once (OpenStack Swift).
func TestGetJSONIfExistsIsOneUnconditionalGet(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, r.Method+" if-match="+r.Header.Get("If-Match"))
		mu.Unlock()
		if strings.HasSuffix(r.URL.Path, "/missing.json") {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `<Error><Code>NoSuchKey</Code><Message>missing</Message></Error>`)
			return
		}
		w.Header().Set("ETag", `"v1"`)
		w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
		_, _ = io.WriteString(w, `{"clusterName":"demo"}`)
	}))
	t.Cleanup(srv.Close)
	client := testClient(t, srv.URL)

	var idx ArchiveIndex
	found, err := client.GetJSONIfExists(context.Background(), "backups", "present.json", &idx)
	if err != nil || !found || idx.ClusterName != "demo" {
		t.Fatalf("found = %v, err = %v, index = %+v", found, err, idx)
	}
	found, err = client.GetJSONIfExists(context.Background(), "backups", "missing.json", &idx)
	if err != nil || found {
		t.Fatalf("missing key: found = %v, err = %v", found, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if want := []string{"GET if-match=", "GET if-match="}; !slices.Equal(seen, want) {
		t.Fatalf("requests = %v, want %v", seen, want)
	}
}

// jsonObjects is an in-memory JSONReader.
type jsonObjects map[string]any

func (o jsonObjects) GetJSONIfExists(_ context.Context, _, key string, v any) (bool, error) {
	obj, ok := o[key]
	if !ok {
		return false, nil
	}
	data, err := json.Marshal(obj)
	if err != nil {
		return false, err
	}
	return true, json.Unmarshal(data, v)
}

// A reader that judges recovery points sees the dead branches the operator
// recorded even before an archiver merged them into the index.
func TestReadArchiveIndexMergesTheDeadBranchRecord(t *testing.T) {
	t.Parallel()
	store := mysqlv1alpha1.S3ObjectStore{Bucket: "b", Path: "p"}
	objects := jsonObjects{
		ArchiveIndexKey(store, "demo"): ArchiveIndex{
			ClusterName: "demo",
			Disowned:    &ArchiveDisowned{GTIDSet: "3e11fa47-71ca-11e1-9e33-c80aa9429562:5"},
		},
		DisownedRecordKey(store, "demo"): ArchiveDisowned{
			GTIDSet: "3e11fa47-71ca-11e1-9e33-c80aa9429562:9",
			Ranges:  []ArchiveDisownedRange{{Domain: 0, Server: 2, After: 10, Through: 20}},
		},
	}
	idx, found, err := ReadArchiveIndex(context.Background(), objects, store, "demo")
	if err != nil || !found {
		t.Fatalf("found = %v, err = %v", found, err)
	}
	if want := "3e11fa47-71ca-11e1-9e33-c80aa9429562:5:9"; idx.Disowned.GTIDSet != want {
		t.Errorf("disowned = %q, want %q", idx.Disowned.GTIDSet, want)
	}
	if len(idx.Disowned.Ranges) != 1 {
		t.Errorf("ranges = %+v, want the recorded one", idx.Disowned.Ranges)
	}

	delete(objects, DisownedRecordKey(store, "demo"))
	idx, _, err = ReadArchiveIndex(context.Background(), objects, store, "demo")
	if err != nil || idx.Disowned.GTIDSet != "3e11fa47-71ca-11e1-9e33-c80aa9429562:5" {
		t.Fatalf("without a record: disowned = %+v, err = %v", idx.Disowned, err)
	}

	delete(objects, ArchiveIndexKey(store, "demo"))
	if _, found, err := ReadArchiveIndex(context.Background(), objects, store, "demo"); err != nil || found {
		t.Fatalf("without an index: found = %v, err = %v", found, err)
	}
}

func TestMergeDisownedOnlyGrows(t *testing.T) {
	t.Parallel()
	into := &ArchiveDisowned{GTIDSet: "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5"}
	grew, err := MergeDisowned(into, &ArchiveDisowned{GTIDSet: "3e11fa47-71ca-11e1-9e33-c80aa9429562:2-3"})
	if err != nil || grew {
		t.Fatalf("a subset grew the set: grew = %v, err = %v", grew, err)
	}
	grew, err = MergeDisowned(into, &ArchiveDisowned{GTIDSet: "3e11fa47-71ca-11e1-9e33-c80aa9429562:7"})
	if err != nil || !grew || into.GTIDSet != "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5:7" {
		t.Fatalf("grew = %v, set = %q, err = %v", grew, into.GTIDSet, err)
	}
}

func TestRetentionRequestApply(t *testing.T) {
	t.Parallel()
	idx := &ArchiveIndex{Segments: []ArchiveSegment{
		{ServerUUID: "a", Binlogs: []string{"binlog.000001", "binlog.000002"}},
		{ServerUUID: "b", Binlogs: []string{"binlog.000009"}},
	}}
	var req RetentionRequest
	req.Add("a", "binlog.000001")
	req.Add("a", "binlog.000001")
	req.Add("c", "binlog.000004")
	if got := req.Binlogs["a"]; len(got) != 1 {
		t.Fatalf("Add named a file twice: %v", got)
	}
	if !req.Apply(idx) {
		t.Fatal("Apply reported no change")
	}
	if want := []string{"binlog.000002"}; !slices.Equal(idx.Segments[0].Binlogs, want) {
		t.Fatalf("segment a lists %v, want %v", idx.Segments[0].Binlogs, want)
	}
	if req.Apply(idx) {
		t.Fatal("applying the same request twice changed the index again")
	}
}

// ListSegments names the server UUID directories from one delimiter listing,
// whichever listing API the store speaks.
func TestListSegmentsReadsTheDirectories(t *testing.T) {
	t.Parallel()
	for _, v1Only := range []bool{false, true} {
		var mu sync.Mutex
		var delimiters []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			if v1Only && q.Get("list-type") == "2" {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `<Error><Code>InvalidArgument</Code><Message>list-type</Message></Error>`)
				return
			}
			mu.Lock()
			delimiters = append(delimiters, q.Get("delimiter"))
			mu.Unlock()
			prefix := q.Get("prefix")
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult>`+
				`<Name>backups</Name><Prefix>`+prefix+`</Prefix><IsTruncated>false</IsTruncated>`+
				`<Contents><Key>`+prefix+`_index.json</Key><Size>2</Size></Contents>`+
				`<CommonPrefixes><Prefix>`+prefix+`uuid-a/</Prefix></CommonPrefixes>`+
				`<CommonPrefixes><Prefix>`+prefix+`uuid-b/</Prefix></CommonPrefixes>`+
				`</ListBucketResult>`)
		}))
		store := mysqlv1alpha1.S3ObjectStore{Bucket: "backups", Path: "p"}
		got, err := ListSegments(context.Background(), testClient(t, srv.URL), store, "demo")
		srv.Close()
		if err != nil {
			t.Fatalf("v1Only=%v: %v", v1Only, err)
		}
		if want := []string{"uuid-a", "uuid-b"}; !slices.Equal(got, want) {
			t.Fatalf("v1Only=%v: segments = %v, want %v", v1Only, got, want)
		}
		if !slices.Equal(delimiters, []string{"/"}) {
			t.Fatalf("v1Only=%v: listings = %v, want one with delimiter /", v1Only, delimiters)
		}
	}
}
