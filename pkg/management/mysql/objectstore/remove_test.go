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
	"encoding/xml"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/minio/minio-go/v7"
)

// deleteStore is an in-memory path-style bucket answering ListObjectsV2,
// single-key DELETE and, unless bulk is nil, the multi-object POST ?delete.
// bulk decides the answer to each multi-object request: it returns the HTTP
// status and body to send, or zero to have the store delete the keys and
// report per-key outcomes through keyError.
type deleteStore struct {
	bucket string
	// bulk, when set, can reject a whole multi-object request.
	bulk func() (status int, body string)
	// keyError, when set, returns the error code to report for one key of a
	// multi-object request, or "" to delete it.
	keyError func(key string) string
	// singleStatus, when set, overrides the answer to a single-key DELETE.
	singleStatus func(key string) int

	mu           sync.Mutex
	objects      map[string]bool
	bulkRequests int
	bulkKeys     int
	singleKeys   []string
}

func newDeleteStore(t *testing.T, keys ...string) (*deleteStore, *Client) {
	t.Helper()
	s := &deleteStore{bucket: "backups", objects: map[string]bool{}}
	for _, k := range keys {
		s.objects[k] = true
	}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	return s, testClient(t, srv.URL)
}

func (s *deleteStore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	path := strings.TrimPrefix(r.URL.Path, "/")
	w.Header().Set("Content-Type", "application/xml")
	switch {
	case r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2":
		s.list(w, r.URL.Query().Get("prefix"))
	case r.Method == http.MethodPost && r.URL.Query().Has("delete"):
		s.bulkDelete(w, r)
	case r.Method == http.MethodDelete:
		key := strings.TrimPrefix(path, s.bucket+"/")
		s.singleKeys = append(s.singleKeys, key)
		if s.singleStatus != nil {
			if status := s.singleStatus(key); status != 0 {
				w.WriteHeader(status)
				_, _ = fmt.Fprintf(w, `<Error><Code>AccessDenied</Code><Key>%s</Key></Error>`, key)
				return
			}
		}
		delete(s.objects, key)
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (s *deleteStore) list(w http.ResponseWriter, prefix string) {
	var keys []string
	for k := range s.objects {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	_, _ = fmt.Fprintf(w, `<ListBucketResult><Name>%s</Name><Prefix>%s</Prefix><KeyCount>%d</KeyCount>`+
		`<MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>`, s.bucket, prefix, len(keys))
	for _, k := range keys {
		_, _ = fmt.Fprintf(w, `<Contents><Key>%s</Key><Size>1</Size></Contents>`, k)
	}
	_, _ = io.WriteString(w, `</ListBucketResult>`)
}

func (s *deleteStore) bulkDelete(w http.ResponseWriter, r *http.Request) {
	s.bulkRequests++
	if s.bulk != nil {
		if status, body := s.bulk(); status != 0 {
			w.WriteHeader(status)
			_, _ = io.WriteString(w, body)
			return
		}
	}
	var req struct {
		Objects []struct{ Key string } `xml:"Object"`
	}
	if err := xml.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	s.bulkKeys += len(req.Objects)
	_, _ = io.WriteString(w, `<DeleteResult>`)
	for _, o := range req.Objects {
		if s.keyError != nil {
			if code := s.keyError(o.Key); code != "" {
				_, _ = fmt.Fprintf(w, `<Error><Key>%s</Key><Code>%s</Code><Message>m</Message></Error>`, o.Key, code)
				continue
			}
		}
		delete(s.objects, o.Key)
		_, _ = fmt.Fprintf(w, `<Deleted><Key>%s</Key></Deleted>`, o.Key)
	}
	_, _ = io.WriteString(w, `</DeleteResult>`)
}

func (s *deleteStore) remaining() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Collect(maps.Keys(s.objects))
}

func manyKeys(prefix string, n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("%sobject-%05d", prefix, i)
	}
	return keys
}

// TestRemovePrefixUsesBulkDelete: a prefix is deleted in batches of 1000 keys
// per request, not one request per object.
func TestRemovePrefixUsesBulkDelete(t *testing.T) {
	t.Parallel()
	keys := manyKeys("demo/", 2500)
	store, client := newDeleteStore(t, append(keys, "other/keep")...)

	if err := client.RemovePrefix(context.Background(), "backups", "demo/"); err != nil {
		t.Fatal(err)
	}
	if got := store.remaining(); !slices.Equal(got, []string{"other/keep"}) {
		t.Fatalf("remaining = %v, want only other/keep", got)
	}
	if store.bulkRequests != 3 || store.bulkKeys != 2500 {
		t.Fatalf("bulk requests = %d covering %d keys, want 3 covering 2500", store.bulkRequests, store.bulkKeys)
	}
	if len(store.singleKeys) != 0 {
		t.Fatalf("single deletes = %d, want 0", len(store.singleKeys))
	}
}

// TestRemovePrefixFallsBackToSingleDeletes: a store that does not implement the
// multi-object API still has the prefix emptied, and the client stops asking
// for it after the first rejection.
func TestRemovePrefixFallsBackToSingleDeletes(t *testing.T) {
	t.Parallel()
	for name, reject := range map[string]struct {
		status int
		code   string
	}{
		"not implemented":    {http.StatusNotImplemented, "NotImplemented"},
		"method not allowed": {http.StatusMethodNotAllowed, "MethodNotAllowed"},
		"bad request":        {http.StatusBadRequest, "InvalidRequest"},
		"no route":           {http.StatusNotFound, ""},
		// Stores that handle the POST as some other request.
		"empty 200":   {http.StatusOK, "-"},
		"listing 200": {http.StatusOK, "<ListBucketResult/>"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			store, client := newDeleteStore(t, manyKeys("a/", 40)...)
			store.bulk = func() (int, string) {
				switch {
				case reject.code == "-":
					return reject.status, ""
				case strings.HasPrefix(reject.code, "<"):
					return reject.status, reject.code
				}
				return reject.status, fmt.Sprintf(`<Error><Code>%s</Code><Message>m</Message></Error>`, reject.code)
			}

			if err := client.RemovePrefix(context.Background(), "backups", "a/"); err != nil {
				t.Fatal(err)
			}
			if got := store.remaining(); len(got) != 0 {
				t.Fatalf("remaining = %v, want none", got)
			}
			if len(store.singleKeys) != 40 {
				t.Fatalf("single deletes = %d, want 40", len(store.singleKeys))
			}

			store.mu.Lock()
			for _, k := range manyKeys("b/", 3) {
				store.objects[k] = true
			}
			store.mu.Unlock()
			if err := client.RemovePrefix(context.Background(), "backups", "b/"); err != nil {
				t.Fatal(err)
			}
			// The rejection is paid once, not once per prefix.
			if store.bulkRequests != 1 {
				t.Fatalf("bulk requests = %d, want 1 (the fallback must latch)", store.bulkRequests)
			}
			if got := store.remaining(); len(got) != 0 {
				t.Fatalf("remaining = %v, want none", got)
			}
		})
	}
}

// TestRemovePrefixReportsWholeRequestFailures: a rejection that is not "this
// API is unsupported", such as a credentials problem, surfaces instead of being
// retried one key at a time.
func TestRemovePrefixReportsWholeRequestFailures(t *testing.T) {
	t.Parallel()
	store, client := newDeleteStore(t, manyKeys("a/", 5)...)
	store.bulk = func() (int, string) {
		return http.StatusForbidden, `<Error><Code>AccessDenied</Code><Message>denied</Message></Error>`
	}

	err := client.RemovePrefix(context.Background(), "backups", "a/")
	if err == nil || !strings.Contains(err.Error(), "AccessDenied") && !strings.Contains(err.Error(), "denied") {
		t.Fatalf("err = %v, want the AccessDenied rejection", err)
	}
	if len(store.singleKeys) != 0 {
		t.Fatalf("single deletes = %d, want 0", len(store.singleKeys))
	}
}

// TestRemovePrefixPerKeyOutcomes: a key reported missing counts as deleted, and
// a key reported failed fails the call.
func TestRemovePrefixPerKeyOutcomes(t *testing.T) {
	t.Parallel()

	t.Run("missing key", func(t *testing.T) {
		t.Parallel()
		store, client := newDeleteStore(t, manyKeys("a/", 3)...)
		store.keyError = func(key string) string {
			if key == "a/object-00001" {
				return minio.NoSuchKey
			}
			return ""
		}
		if err := client.RemovePrefix(context.Background(), "backups", "a/"); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("failed key", func(t *testing.T) {
		t.Parallel()
		store, client := newDeleteStore(t, manyKeys("a/", 3)...)
		store.keyError = func(key string) string {
			if key == "a/object-00001" {
				return "AccessDenied"
			}
			return ""
		}
		err := client.RemovePrefix(context.Background(), "backups", "a/")
		if err == nil || !strings.Contains(err.Error(), "a/object-00001") {
			t.Fatalf("err = %v, want the failure of a/object-00001", err)
		}
		if store.bulkRequests != 1 || len(store.singleKeys) != 0 {
			t.Fatalf("bulk requests = %d, single deletes = %d; a per-key failure must not trigger the fallback",
				store.bulkRequests, len(store.singleKeys))
		}
	})
}

// TestRemoveKeysSingleDeleteFailure: on the fallback path a failed delete is
// reported, not swallowed by the concurrency.
func TestRemoveKeysSingleDeleteFailure(t *testing.T) {
	t.Parallel()
	keys := manyKeys("a/", 50)
	store, client := newDeleteStore(t, keys...)
	store.bulk = func() (int, string) {
		return http.StatusNotImplemented, `<Error><Code>NotImplemented</Code></Error>`
	}
	store.singleStatus = func(key string) int {
		if key == "a/object-00030" {
			return http.StatusForbidden
		}
		return 0
	}
	if err := client.RemoveKeys(context.Background(), "backups", keys); err == nil {
		t.Fatal("RemoveKeys succeeded, want the a/object-00030 failure")
	}
}

func TestRemoveKeysEmpty(t *testing.T) {
	t.Parallel()
	store, client := newDeleteStore(t)
	if err := client.RemoveKeys(context.Background(), "backups", nil); err != nil {
		t.Fatal(err)
	}
	if store.bulkRequests != 0 {
		t.Fatalf("bulk requests = %d, want 0", store.bulkRequests)
	}
}

func TestIsUnsupportedBulkDelete(t *testing.T) {
	t.Parallel()

	cases := map[string]struct {
		err  error
		want bool
	}{
		"nil":                {err: nil, want: false},
		"not implemented":    {err: minio.ErrorResponse{StatusCode: 501, Code: "NotImplemented"}, want: true},
		"method not allowed": {err: minio.ErrorResponse{StatusCode: 405, Code: "MethodNotAllowed"}, want: true},
		"unrouted":           {err: minio.ErrorResponse{StatusCode: 404}, want: true},
		"malformed":          {err: minio.ErrorResponse{StatusCode: 400, Code: "MalformedXML"}, want: true},
		"unreadable 200":     {err: minio.ErrorResponse{StatusCode: 200}, want: true},
		"other document":     {err: xml.UnmarshalError("expected element type <DeleteResult>"), want: true},
		"not xml":            {err: &xml.SyntaxError{Msg: "unexpected EOF"}, want: true},
		"bad credentials":    {err: minio.ErrorResponse{StatusCode: 403, Code: "AccessDenied"}, want: false},
		"server exploding":   {err: minio.ErrorResponse{StatusCode: 500, Code: "InternalError"}, want: false},
		"transport error":    {err: fmt.Errorf("connection refused"), want: false},
		// Per-key outcomes inside a successful request carry no status.
		"per-key missing": {err: minio.ErrorResponse{Code: minio.NoSuchKey}, want: false},
		"per-key failure": {err: minio.ErrorResponse{Code: "NotImplemented"}, want: false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if got := isUnsupportedBulkDelete(tc.err); got != tc.want {
				t.Fatalf("isUnsupportedBulkDelete(%v) = %t, want %t", tc.err, got, tc.want)
			}
		})
	}
}
