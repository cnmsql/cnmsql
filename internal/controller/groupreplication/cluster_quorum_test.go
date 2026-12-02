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

package groupreplication

import (
	"math"
	"testing"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/internal/controller/topology"
	mysqlgr "github.com/cnmsql/cnmsql/pkg/management/mysql/groupreplication"
)

func onlineMember(name, role string) mysqlv1alpha1.GroupMember {
	return mysqlv1alpha1.GroupMember{Instance: name, State: mysqlgr.MemberStateOnline, Role: role}
}

// GTID sets where demo-2 strictly dominates demo-1 (contains its single
// transaction plus more), and demo-3 has a divergent transaction.
const (
	gtidShort     = "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-10"
	gtidLong      = "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-20"
	gtidDivergent = "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5,AAAAAAAA-71CA-11E1-9E33-C80AA9429562:1-3"
	clusterName   = "demo"
	namespaceName = "prod"
)

func TestSelectQuorumSurvivor(t *testing.T) {
	tests := []struct {
		name   string
		online []mysqlv1alpha1.GroupMember
		gtids  map[string]string
		want   string
		wantOK bool
	}{
		{
			name:   "no online members is unrecoverable",
			online: nil,
			wantOK: false,
		},
		{
			name:   "lone survivor is taken as-is",
			online: []mysqlv1alpha1.GroupMember{onlineMember("demo-1", mysqlgr.MemberRoleSecondary)},
			gtids:  map[string]string{},
			want:   "demo-1",
			wantOK: true,
		},
		{
			name: "surviving primary is authoritative regardless of GTID",
			online: []mysqlv1alpha1.GroupMember{
				onlineMember("demo-1", mysqlgr.MemberRoleSecondary),
				onlineMember("demo-2", mysqlgr.MemberRolePrimary),
			},
			gtids:  map[string]string{"demo-1": gtidLong, "demo-2": gtidShort},
			want:   "demo-2",
			wantOK: true,
		},
		{
			name: "most-advanced secondary wins by GTID dominance",
			online: []mysqlv1alpha1.GroupMember{
				onlineMember("demo-1", mysqlgr.MemberRoleSecondary),
				onlineMember("demo-2", mysqlgr.MemberRoleSecondary),
			},
			gtids:  map[string]string{"demo-1": gtidShort, "demo-2": gtidLong},
			want:   "demo-2",
			wantOK: true,
		},
		{
			name: "lexically-first but stale member is NOT chosen",
			online: []mysqlv1alpha1.GroupMember{
				onlineMember("demo-1", mysqlgr.MemberRoleSecondary),
				onlineMember("demo-9", mysqlgr.MemberRoleSecondary),
			},
			gtids:  map[string]string{"demo-1": gtidShort, "demo-9": gtidLong},
			want:   "demo-9",
			wantOK: true,
		},
		{
			name: "incomparable GTID sets are unrecoverable",
			online: []mysqlv1alpha1.GroupMember{
				onlineMember("demo-1", mysqlgr.MemberRoleSecondary),
				onlineMember("demo-2", mysqlgr.MemberRoleSecondary),
			},
			gtids:  map[string]string{"demo-1": gtidLong, "demo-2": gtidDivergent},
			wantOK: false,
		},
		{
			name: "missing GTID for candidates is unrecoverable",
			online: []mysqlv1alpha1.GroupMember{
				onlineMember("demo-1", mysqlgr.MemberRoleSecondary),
				onlineMember("demo-2", mysqlgr.MemberRoleSecondary),
			},
			gtids:  map[string]string{},
			wantOK: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := selectQuorumSurvivor(tt.online, tt.gtids)
			if ok != tt.wantOK {
				t.Fatalf("ok = %v, want %v", ok, tt.wantOK)
			}
			if ok && got.Instance != tt.want {
				t.Fatalf("survivor = %q, want %q", got.Instance, tt.want)
			}
		})
	}
}

func TestComputeForceQuorumRecoveryAddressIsFQDN(t *testing.T) {
	r := &Reconciler{}
	cluster := &mysqlv1alpha1.Cluster{}
	cluster.Name = clusterName
	cluster.Namespace = namespaceName
	cluster.Status.GroupReplication = &mysqlv1alpha1.GroupReplicationStatus{
		HasQuorum: false,
		Members: []mysqlv1alpha1.GroupMember{
			onlineMember("demo-1", mysqlgr.MemberRolePrimary),
		},
	}

	recovery := r.ComputeForceQuorumRecovery(cluster, map[string]string{"demo-1": gtidLong})
	if recovery == nil {
		t.Fatal("expected a recovery plan, got nil")
	}
	if recovery.Survivor != "demo-1" {
		t.Fatalf("survivor = %q, want demo-1", recovery.Survivor)
	}
	// The force_members address must match group_replication_local_address, i.e.
	// the XCom FQDN, not the bare Pod name.
	want := "demo-1.prod.svc:33061"
	if recovery.ForceMembers != want {
		t.Fatalf("forceMembers = %q, want %q", recovery.ForceMembers, want)
	}
}

func TestComputeForceQuorumRecoverySkippedWhenQuorate(t *testing.T) {
	r := &Reconciler{}
	cluster := &mysqlv1alpha1.Cluster{}
	cluster.Status.GroupReplication = &mysqlv1alpha1.GroupReplicationStatus{HasQuorum: true}
	if got := r.ComputeForceQuorumRecovery(cluster, nil); got != nil {
		t.Fatalf("expected nil recovery for a quorate group, got %+v", got)
	}
}

func TestSelectRebootstrapSurvivor(t *testing.T) {
	tests := []struct {
		name       string
		gtids      map[string]string
		configured int
		want       string
		wantOK     bool
	}{
		{
			name:       "most-advanced reachable member wins",
			gtids:      map[string]string{"demo-0": gtidShort, "demo-1": gtidLong, "demo-2": gtidShort},
			configured: 3,
			want:       "demo-1",
			wantOK:     true,
		},
		{
			name:       "an unreachable member makes re-bootstrap unsafe",
			gtids:      map[string]string{"demo-0": gtidShort, "demo-1": gtidLong},
			configured: 3,
			wantOK:     false,
		},
		{
			name:       "divergent histories are unrecoverable",
			gtids:      map[string]string{"demo-0": gtidLong, "demo-1": gtidDivergent},
			configured: 2,
			wantOK:     false,
		},
		{
			name:       "identical GTID sets pick deterministically (lexically first)",
			gtids:      map[string]string{"demo-2": gtidLong, "demo-0": gtidLong, "demo-1": gtidLong},
			configured: 3,
			want:       "demo-0",
			wantOK:     true,
		},
		{
			name:       "no instances is unrecoverable",
			gtids:      map[string]string{},
			configured: 3,
			wantOK:     false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := selectRebootstrapSurvivor(tt.gtids, tt.configured, "")
			if ok != tt.wantOK {
				t.Fatalf("ok = %v, want %v", ok, tt.wantOK)
			}
			if ok && got != tt.want {
				t.Fatalf("survivor = %q, want %q", got, tt.want)
			}
		})
	}
}

// In a total outage no member is ONLINE, so the group view (and gr.Members) is
// empty; recovery must fall through to re-bootstrap selection by GTID.
func TestComputeForceQuorumRecoveryRebootstrapsOnTotalOutage(t *testing.T) {
	r := &Reconciler{}
	cluster := &mysqlv1alpha1.Cluster{}
	cluster.Name = clusterName
	cluster.Namespace = namespaceName
	cluster.Spec.Instances = 3
	cluster.Status.GroupReplication = &mysqlv1alpha1.GroupReplicationStatus{
		Bootstrapped: true,
		HasQuorum:    false,
		Members:      nil, // no ONLINE view survived
	}

	gtids := map[string]string{"demo-0": gtidShort, "demo-1": gtidLong, "demo-2": gtidShort}
	recovery := r.ComputeForceQuorumRecovery(cluster, gtids)
	if recovery == nil {
		t.Fatal("expected a re-bootstrap recovery plan, got nil")
	}
	if recovery.Action != topology.QuorumRecoveryRebootstrap {
		t.Fatalf("action = %q, want %q", recovery.Action, topology.QuorumRecoveryRebootstrap)
	}
	if recovery.Survivor != "demo-1" {
		t.Fatalf("survivor = %q, want demo-1", recovery.Survivor)
	}
	if recovery.ForceMembers != "" {
		t.Fatalf("ForceMembers = %q, want empty for re-bootstrap", recovery.ForceMembers)
	}
}

// totalOutageCluster is a three-member cluster whose group view is gone and whose
// last-seen primary is the given instance.
func totalOutageCluster(lastPrimary string) *mysqlv1alpha1.Cluster {
	cluster := &mysqlv1alpha1.Cluster{}
	cluster.Name = clusterName
	cluster.Namespace = namespaceName
	cluster.Spec.Instances = 3
	cluster.Status.CurrentPrimary = lastPrimary
	cluster.Status.GroupReplication = &mysqlv1alpha1.GroupReplicationStatus{
		Bootstrapped: true,
		HasQuorum:    false,
		Members:      nil, // no ONLINE view survived
	}
	return cluster
}

// The last-seen primary is not authoritative after a total outage: a primary
// killed between the group delivering a transaction and its own local commit
// comes back behind a secondary that applied it. Re-bootstrapping from that
// primary leaves the secondary with a transaction the new group lacks, so it can
// never rejoin. The survivor must be the member whose GTID set dominates.
func TestComputeForceQuorumRecoveryIgnoresLastSeenPrimaryThatIsBehind(t *testing.T) {
	r := &Reconciler{}
	cluster := totalOutageCluster("demo-2")

	gtids := map[string]string{"demo-1": gtidLong, "demo-2": gtidShort, "demo-3": gtidShort}
	recovery := r.ComputeForceQuorumRecovery(cluster, gtids)
	if recovery == nil {
		t.Fatal("expected a re-bootstrap recovery plan, got nil")
	}
	if recovery.Action != topology.QuorumRecoveryRebootstrap {
		t.Fatalf("action = %q, want %q", recovery.Action, topology.QuorumRecoveryRebootstrap)
	}
	if recovery.Survivor != "demo-1" {
		t.Fatalf("survivor = %q, want demo-1 (the most-advanced member, not the last-seen primary)", recovery.Survivor)
	}
}

// Knowing only the last-seen primary's GTID proves nothing about the members
// that have not reported yet, so recovery waits for all of them.
func TestComputeForceQuorumRecoveryWaitsForEveryMemberDespiteLastSeenPrimary(t *testing.T) {
	r := &Reconciler{}
	cluster := totalOutageCluster("demo-2")

	if got := r.ComputeForceQuorumRecovery(cluster, map[string]string{"demo-2": gtidLong}); got != nil {
		t.Fatalf("expected nil recovery until every member reported its GTID, got %+v", got)
	}
}

// When several members hold the same, dominating GTID set, the last-seen primary
// is preferred so the primary stays where it was before the outage.
func TestComputeForceQuorumRecoveryPrefersLastSeenPrimaryAmongEquals(t *testing.T) {
	r := &Reconciler{}
	cluster := totalOutageCluster("demo-2")

	gtids := map[string]string{"demo-1": gtidLong, "demo-2": gtidLong, "demo-3": gtidShort}
	recovery := r.ComputeForceQuorumRecovery(cluster, gtids)
	if recovery == nil {
		t.Fatal("expected a re-bootstrap recovery plan, got nil")
	}
	if recovery.Survivor != "demo-2" {
		t.Fatalf("survivor = %q, want demo-2 (the last-seen primary, tied for most advanced)", recovery.Survivor)
	}
}

// A total outage where one member is unreachable cannot be proven safe; the
// cluster stays Blocked rather than re-bootstrapping from a possibly-behind member.
func TestComputeForceQuorumRecoveryRebootstrapBlockedWhenMemberMissing(t *testing.T) {
	r := &Reconciler{}
	cluster := &mysqlv1alpha1.Cluster{}
	cluster.Spec.Instances = 3
	cluster.Status.GroupReplication = &mysqlv1alpha1.GroupReplicationStatus{
		Bootstrapped: true,
		HasQuorum:    false,
	}
	gtids := map[string]string{"demo-0": gtidShort, "demo-1": gtidLong}
	if got := r.ComputeForceQuorumRecovery(cluster, gtids); got != nil {
		t.Fatalf("expected nil recovery when a member is unreachable, got %+v", got)
	}
}

func TestQuorumClampsNonPositiveMemberCounts(t *testing.T) {
	tests := []struct {
		members int
		want    int
	}{
		{members: -1, want: 1},
		{members: 0, want: 1},
		{members: 1, want: 1},
		{members: 3, want: 2},
		{members: 5, want: 3},
		{members: math.MaxInt, want: math.MaxInt/2 + 1},
	}
	for _, tt := range tests {
		if got := quorum(tt.members); got != tt.want {
			t.Fatalf("quorum(%d) = %d, want %d", tt.members, got, tt.want)
		}
	}
}

// An instances value beyond math.MaxInt32 used to wrap negative on the way into
// the quorum math, which made an empty group look quorate. The guards must stay
// blocking instead.
func TestQuorumGuardsWithOversizedInstanceCount(t *testing.T) {
	r := &Reconciler{}
	cluster := &mysqlv1alpha1.Cluster{}
	cluster.Spec.Instances = math.MaxInt32 + 1
	cluster.Status.GroupReplication = &mysqlv1alpha1.GroupReplicationStatus{
		Members: []mysqlv1alpha1.GroupMember{onlineMember("demo-0", mysqlgr.MemberRolePrimary)},
	}

	if got := r.FenceQuorumGuard(cluster, []string{"demo-0"}); got == nil || !got.Blocked {
		t.Fatalf("FenceQuorumGuard = %+v, want a blocking result", got)
	}
	if got := r.ScaleDownQuorumGuard(cluster, "demo-0"); got != nil {
		t.Fatalf("ScaleDownQuorumGuard = %+v, want nil", got)
	}

	primary, replica := r.PDBMaxUnavailable(cluster)
	if primary.IntValue() < 0 {
		t.Fatalf("primary maxUnavailable = %d, want a non-negative budget", primary.IntValue())
	}
	if replica.IntValue() != 0 {
		t.Fatalf("replica maxUnavailable = %d, want 0", replica.IntValue())
	}
}

func TestQuorumGuardsWithNonPositiveInstanceCount(t *testing.T) {
	r := &Reconciler{}
	cluster := &mysqlv1alpha1.Cluster{}
	cluster.Spec.Instances = 0
	cluster.Status.GroupReplication = &mysqlv1alpha1.GroupReplicationStatus{}

	if got := r.FenceQuorumGuard(cluster, nil); got == nil || !got.Blocked {
		t.Fatalf("FenceQuorumGuard = %+v, want a blocking result for an empty group", got)
	}
	if got := r.ScaleDownQuorumGuard(cluster, "demo-0"); got == nil || !got.Blocked {
		t.Fatalf("ScaleDownQuorumGuard = %+v, want a blocking result", got)
	}
	primary, _ := r.PDBMaxUnavailable(cluster)
	if primary.IntValue() != 0 {
		t.Fatalf("primary maxUnavailable = %d, want 0", primary.IntValue())
	}
}
