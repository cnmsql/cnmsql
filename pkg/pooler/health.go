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
	"bufio"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/cnmsql/cnmsql/api/v1alpha1"
)

// health is the state behind the pod's probes and the operator's /applied
// read. It is safe for concurrent use.
type health struct {
	// mainListening reports whether ProxySQL's main listener is open.
	mainListening func() bool

	mu             sync.Mutex
	childRunning   bool
	serversApplied bool
	usersApplied   bool
	appliedHash    string
	unsupported    string
}

func newHealth(mainListening func() bool) *health {
	return &health{mainListening: mainListening}
}

// listeningOn reports whether a TCP socket listens on port, read from the
// tcp and tcp6 tables under procNet (/proc/net in a pod). It replaces a
// connect to the port: ProxySQL logs every connection that closes before
// the handshake as "Closing unhealthy client connection", which a 2-second
// readiness probe turned into constant warnings.
func listeningOn(procNet string, port int) bool {
	want := fmt.Sprintf(":%04X", port)
	for _, name := range []string{"tcp", "tcp6"} {
		f, err := os.Open(filepath.Join(procNet, name))
		if err != nil {
			continue
		}
		sc := bufio.NewScanner(f)
		sc.Scan() // header
		for sc.Scan() {
			// sl local_address rem_address st ...; st 0A is LISTEN.
			fields := strings.Fields(sc.Text())
			if len(fields) > 3 && strings.HasSuffix(fields[1], want) && fields[3] == "0A" {
				_ = f.Close()
				return true
			}
		}
		_ = f.Close()
	}
	return false
}

func (h *health) setChildRunning(running bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.childRunning = running
}

// markServersApplied records the routing hash the pod now runs.
func (h *health) markServersApplied(hash string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.serversApplied = true
	h.appliedHash = hash
}

func (h *health) markUsersApplied() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.usersApplied = true
}

// reset forgets the applied routing and users, after ProxySQL lost its runtime
// state: the pod is unready and /applied unanswered until both apply again.
func (h *health) reset() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.serversApplied = false
	h.usersApplied = false
	h.appliedHash = ""
}

// setUnsupported keeps the pod unready with the given reason.
func (h *health) setUnsupported(message string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.unsupported = message
}

// applied returns the last applied routing hash, empty before the first apply.
func (h *health) applied() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.appliedHash
}

func (h *health) usersSynced() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.usersApplied
}

// handler serves /healthz (the ProxySQL child runs), /readyz (routing and
// users applied once, a supported version, and the main listener is open) and
// /applied (the last applied routing hash).
func (h *health) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		h.mu.Lock()
		running := h.childRunning
		h.mu.Unlock()
		if !running {
			http.Error(w, "proxysql is not running", http.StatusServiceUnavailable)
			return
		}
		_, _ = fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		h.mu.Lock()
		unsupported, servers, users := h.unsupported, h.serversApplied, h.usersApplied
		h.mu.Unlock()
		switch {
		case unsupported != "":
			http.Error(w, v1alpha1.PoolerConditionUnsupportedVersion+": "+unsupported, http.StatusServiceUnavailable)
			return
		case !servers:
			http.Error(w, "routing not applied yet", http.StatusServiceUnavailable)
			return
		case !users:
			http.Error(w, "users not synced yet", http.StatusServiceUnavailable)
			return
		}
		if !h.mainListening() {
			http.Error(w, "proxysql main listener not open", http.StatusServiceUnavailable)
			return
		}
		_, _ = fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("GET /applied", func(w http.ResponseWriter, _ *http.Request) {
		hash := h.applied()
		if hash == "" {
			http.Error(w, "routing not applied yet", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = fmt.Fprintln(w, hash)
	})
	return mux
}
