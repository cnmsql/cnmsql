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
	"os"
	"path/filepath"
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
	listening := true
	h := newHealth(func() bool { return listening })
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

	listening = false
	if code, _ := get(t, handler, "/readyz"); code != http.StatusServiceUnavailable {
		t.Fatalf("/readyz with the main port closed = %d", code)
	}
}

func TestHealthUnsupportedVersion(t *testing.T) {
	h := newHealth(func() bool { return true })
	h.markServersApplied("x")
	h.markUsersApplied()
	h.setUnsupported("ProxySQL 2.7.4 is below the minimum 3.0")
	code, body := get(t, h.handler(), "/readyz")
	if code != http.StatusServiceUnavailable || !strings.Contains(body, "UnsupportedVersion") {
		t.Fatalf("/readyz = %d %q", code, body)
	}
}

// procNetHeader is the first line of /proc/net/tcp and tcp6.
const procNetHeader = "  sl  local_address rem_address   st tx_queue rx_queue " +
	"tr tm->when retrnsmt   uid  timeout inode\n"

func TestListeningOn(t *testing.T) {
	for _, tc := range []struct {
		name      string
		tcp, tcp6 string
		want      bool
	}{{
		// ProxySQL binds 0.0.0.0:6033 (0x1791) once per thread.
		name: "listening on all IPv4 addresses",
		tcp: procNetHeader +
			"   0: 0100007F:1790 00000000:0000 0A 00000000:00000000 00:00000000 00000000   999        0 225112 1\n" +
			"   1: 00000000:1791 00000000:0000 0A 00000000:00000000 00:00000000 00000000   999        0 229009 1\n",
		want: true,
	}, {
		name: "listening on IPv6 only",
		tcp6: procNetHeader +
			"   0: 00000000000000000000000000000000:1791 00000000000000000000000000000000:0000 0A " +
			"00000000:00000000 00:00000000 00000000   999        0 1 1\n",
		want: true,
	}, {
		name: "only a client connection from the port",
		tcp: procNetHeader +
			"   0: 0100007F:1791 0100007F:D431 01 00000000:00000000 00:00000000 00000000   999        0 1 1\n",
	}, {
		name: "another port ending in the same digits",
		tcp: procNetHeader +
			"   0: 00000000:11791 00000000:0000 0A 00000000:00000000 00:00000000 00000000   999        0 1 1\n" +
			"   1: 00000000:0791 00000000:0000 0A 00000000:00000000 00:00000000 00000000   999        0 1 1\n",
	}, {
		name: "no tables",
	}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for name, content := range map[string]string{"tcp": tc.tcp, "tcp6": tc.tcp6} {
				if content == "" {
					continue
				}
				if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if got := listeningOn(dir, mainPort); got != tc.want {
				t.Fatalf("listeningOn = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestListeningOnProcNet(t *testing.T) {
	if _, err := os.Stat("/proc/net/tcp"); err != nil {
		t.Skip("no /proc/net/tcp on this platform")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	if !listeningOn("/proc/net", port) {
		t.Fatalf("port %d is listening but not reported", port)
	}
	_ = ln.Close()
	if listeningOn("/proc/net", port) {
		t.Fatalf("port %d is closed but reported listening", port)
	}
}
