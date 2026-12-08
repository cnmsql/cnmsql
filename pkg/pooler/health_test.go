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

package pooler

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func get(t *testing.T, h http.Handler, path string) (int, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	body, _ := io.ReadAll(rec.Body)
	return rec.Code, string(body)
}

func TestHealthEndpoints(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()

	h := newHealth(ln.Addr().String())
	handler := h.handler()

	if code, _ := get(t, handler, "/healthz"); code != http.StatusServiceUnavailable {
		t.Fatalf("/healthz before the child runs = %d", code)
	}
	h.setChildRunning(true)
	if code, _ := get(t, handler, "/healthz"); code != http.StatusOK {
		t.Fatalf("/healthz with the child running = %d", code)
	}

	if code, _ := get(t, handler, "/readyz"); code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz before any apply = %d", code)
	}
	if code, _ := get(t, handler, "/applied"); code != http.StatusServiceUnavailable {
		t.Fatalf("/applied before any apply = %d", code)
	}

	h.markServersApplied("abc123")
	if code, _ := get(t, handler, "/readyz"); code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz before users applied = %d", code)
	}
	h.markUsersApplied()
	if code, body := get(t, handler, "/readyz"); code != http.StatusOK {
		t.Fatalf("/readyz after apply = %d %s", code, body)
	}
	if code, body := get(t, handler, "/applied"); code != http.StatusOK || strings.TrimSpace(body) != "abc123" {
		t.Fatalf("/applied = %d %q", code, body)
	}

	_ = ln.Close()
	if code, _ := get(t, handler, "/readyz"); code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz with the main port closed = %d", code)
	}
}

func TestHealthUnsupportedVersion(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	h := newHealth(ln.Addr().String())
	h.markServersApplied("x")
	h.markUsersApplied()
	h.setUnsupported("ProxySQL 2.7.4 is below the minimum 3.0")
	code, body := get(t, h.handler(), "/readyz")
	if code != http.StatusServiceUnavailable || !strings.Contains(body, "UnsupportedVersion") {
		t.Fatalf("/readyz = %d %q", code, body)
	}
}
