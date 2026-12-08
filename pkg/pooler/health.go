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
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/cnmsql/cnmsql/api/v1alpha1"
)

// mainDialTimeout bounds the readiness dial to ProxySQL's main listener.
const mainDialTimeout = time.Second

// health is the state behind the pod's probes and the operator's /applied
// read. It is safe for concurrent use.
type health struct {
	mainAddr string

	mu             sync.Mutex
	childRunning   bool
	serversApplied bool
	usersApplied   bool
	appliedHash    string
	unsupported    string
}

func newHealth(mainAddr string) *health {
	return &health{mainAddr: mainAddr}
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
// users applied once, a supported version, and the main listener answers) and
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
		conn, err := net.DialTimeout("tcp", h.mainAddr, mainDialTimeout)
		if err != nil {
			http.Error(w, "proxysql main listener not answering", http.StatusServiceUnavailable)
			return
		}
		_ = conn.Close()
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
