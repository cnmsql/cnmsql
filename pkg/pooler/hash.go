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

// Package pooler holds code shared by the operator's Pooler controller and the
// in-pod pooler manager.
package pooler

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"maps"
	"slices"
	"strings"

	"github.com/cnmsql/cnmsql/api/v1alpha1"
)

// routingInput is the canonical form of everything a pooler pod applies from
// its Pooler. Field order is fixed by the struct, and encoding/json writes map
// keys sorted, so the encoding does not depend on map iteration order.
type routingInput struct {
	Servers      []v1alpha1.PoolerServer `json:"servers"`
	Split        bool                    `json:"split"`
	Consistency  string                  `json:"consistency"`
	ReadOnlyPort bool                    `json:"readOnlyPort"`
	Parameters   map[string]string       `json:"parameters"`
	Paused       bool                    `json:"paused"`
}

// RoutingHash is the hex SHA-256 of the canonical JSON of the routing a pooler
// pod applies: the servers, the read/write split, the read-only port, the
// ProxySQL parameters and the paused flag. The operator compares it with what
// each pod reports on /applied (RoutingApplied), and the in-pod manager stores
// it after applying, so both sides must call this with the same inputs.
//
// The hash is stable across map iteration order and server order (servers are
// sorted by hostgroup, instance, host, port), and a defaulted field hashes the
// same as its explicit default (readOnlyPort true, consistency Eventual), so a
// Pooler read with or without the CRD defaults gives one value.
func RoutingHash(servers []v1alpha1.PoolerServer, spec *v1alpha1.PoolerSpec) string {
	in := routingInput{
		Servers:      slices.Clone(servers),
		Consistency:  v1alpha1.PoolerConsistencyEventual,
		ReadOnlyPort: true,
		Parameters:   map[string]string{},
	}
	if in.Servers == nil {
		in.Servers = []v1alpha1.PoolerServer{}
	}
	slices.SortFunc(in.Servers, func(a, b v1alpha1.PoolerServer) int {
		return cmp.Or(
			strings.Compare(a.Hostgroup, b.Hostgroup),
			strings.Compare(a.Instance, b.Instance),
			strings.Compare(a.Host, b.Host),
			cmp.Compare(a.Port, b.Port),
		)
	})
	if spec != nil {
		if s := spec.ReadWriteSplit; s != nil {
			in.Split = s.Enabled
			if s.Consistency != "" {
				in.Consistency = s.Consistency
			}
		}
		if spec.ReadOnlyPort != nil {
			in.ReadOnlyPort = *spec.ReadOnlyPort
		}
		if spec.ProxySQL != nil {
			maps.Copy(in.Parameters, spec.ProxySQL.Parameters)
		}
		in.Paused = spec.Paused
	}
	// Marshalling plain strings, bools, ints and a string map cannot fail.
	payload, _ := json.Marshal(in)
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}
