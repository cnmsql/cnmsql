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
	"testing"

	"github.com/cnmsql/cnmsql/api/v1alpha1"
)

func hashServers() []v1alpha1.PoolerServer {
	return []v1alpha1.PoolerServer{
		{Hostgroup: v1alpha1.PoolerHostgroupWriter, Instance: "c-1", Host: "c-1.ns.svc", Port: 3306,
			State: v1alpha1.PoolerServerOnline, Weight: 1},
		{Hostgroup: v1alpha1.PoolerHostgroupReplica, Instance: "c-2", Host: "c-2.ns.svc", Port: 3306,
			State: v1alpha1.PoolerServerOnline, Weight: 1000},
	}
}

func TestRoutingHashStable(t *testing.T) {
	t.Parallel()

	// Go randomises map iteration, so building the same map many times in
	// different insertion orders exercises the ordering.
	specA := &v1alpha1.PoolerSpec{ProxySQL: &v1alpha1.ProxySQLConfiguration{Parameters: map[string]string{}}}
	specB := &v1alpha1.PoolerSpec{ProxySQL: &v1alpha1.ProxySQLConfiguration{Parameters: map[string]string{}}}
	keys := []string{
		"mysql-max_connections", "mysql-threads", "mysql-poll_timeout",
		"mysql-wait_timeout", "mysql-a", "mysql-z",
	}
	for i, k := range keys {
		specA.ProxySQL.Parameters[k] = k
		specB.ProxySQL.Parameters[keys[len(keys)-1-i]] = keys[len(keys)-1-i]
	}
	want := RoutingHash(hashServers(), specA)
	for range 50 {
		if got := RoutingHash(hashServers(), specB); got != want {
			t.Fatalf("RoutingHash differs across map orders: %s vs %s", got, want)
		}
	}

	// Server order does not matter either.
	reversed := hashServers()
	reversed[0], reversed[1] = reversed[1], reversed[0]
	if got := RoutingHash(reversed, specA); got != want {
		t.Errorf("RoutingHash depends on server order: %s vs %s", got, want)
	}

	// Defaults are equivalent to their explicit values.
	readOnly := true
	explicit := specA.DeepCopy()
	explicit.ReadOnlyPort = &readOnly
	explicit.ReadWriteSplit = &v1alpha1.ReadWriteSplitConfiguration{Consistency: v1alpha1.PoolerConsistencyEventual}
	if got := RoutingHash(hashServers(), explicit); got != want {
		t.Errorf("RoutingHash differs for defaulted spec: %s vs %s", got, want)
	}

	changed := hashServers()
	changed[1].State = v1alpha1.PoolerServerOfflineSoft
	if got := RoutingHash(changed, specA); got == want {
		t.Error("RoutingHash unchanged after a server state change")
	}
	paused := specA.DeepCopy()
	paused.Paused = true
	if got := RoutingHash(hashServers(), paused); got == want {
		t.Error("RoutingHash unchanged after pausing")
	}
	split := specA.DeepCopy()
	split.ReadWriteSplit = &v1alpha1.ReadWriteSplitConfiguration{Enabled: true}
	if got := RoutingHash(hashServers(), split); got == want {
		t.Error("RoutingHash unchanged after enabling the split")
	}
	if len(want) != 64 {
		t.Errorf("RoutingHash = %q, want 64 hex characters", want)
	}
}
