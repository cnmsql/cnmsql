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

package controller

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
)

func routingPod(name, role string, ready bool) corev1.Pod {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "ns",
			Labels: map[string]string{
				instanceLabel: name,
				roleLabel:     role,
				routableLabel: routableTrue,
			},
		},
		Status: corev1.PodStatus{Conditions: []corev1.PodCondition{
			{Type: corev1.PodReady, Status: status},
		}},
	}
}

func routingCluster(current, target string, fenced ...string) *mysqlv1alpha1.Cluster {
	cluster := &mysqlv1alpha1.Cluster{ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: "ns"}}
	cluster.Status.CurrentPrimary = current
	cluster.Status.TargetPrimary = target
	cluster.Status.FencedInstances = fenced
	return cluster
}

func srv(group, instance, state string, weight int32) mysqlv1alpha1.PoolerServer {
	return mysqlv1alpha1.PoolerServer{
		Hostgroup: group, Instance: instance, Host: instance + ".ns.svc",
		Port: 3306, State: state, Weight: weight,
	}
}

func TestComputePoolerServers(t *testing.T) {
	const (
		w  = mysqlv1alpha1.PoolerHostgroupWriter
		sr = mysqlv1alpha1.PoolerHostgroupSplitReader
		rp = mysqlv1alpha1.PoolerHostgroupReplica
		on = mysqlv1alpha1.PoolerServerOnline
		so = mysqlv1alpha1.PoolerServerOfflineSoft
		ha = mysqlv1alpha1.PoolerServerOfflineHard
	)
	threePods := func() []corev1.Pod {
		return []corev1.Pod{
			routingPod("c-1", rolePrimary, true),
			routingPod("c-2", roleReplica, true),
			routingPod("c-3", roleReplica, true),
		}
	}
	notReady := threePods()
	notReady[1] = routingPod("c-2", roleReplica, false)
	unroutable := threePods()
	unroutable[2].Labels[routableLabel] = routableFalse
	deleting := threePods()
	deleting[2].DeletionTimestamp = &metav1.Time{}
	failedOver := []corev1.Pod{
		routingPod("c-1", roleReplica, true),
		routingPod("c-2", rolePrimary, true),
	}
	noLabel := threePods()
	delete(noLabel[1].Labels, instanceLabel)
	replicaCluster := routingCluster("c-1", "c-1")
	replicaCluster.Spec.Replica = &mysqlv1alpha1.ReplicaClusterConfiguration{Enabled: new(true)}

	fencedReplicaCluster := replicaCluster.DeepCopy()
	fencedReplicaCluster.Status.FencedInstances = []string{"c-1"}

	grCluster := routingCluster("c-2", "c-2")
	grCluster.Spec.Replication = &mysqlv1alpha1.ReplicationConfiguration{Mode: mysqlv1alpha1.ReplicationModeGroupReplication}
	grPods := []corev1.Pod{
		routingPod("c-1", roleReplica, true),
		routingPod("c-2", rolePrimary, true),
		routingPod("c-3", roleReplica, true),
	}
	stalePods := threePods() // c-1 still labelled primary
	replicaNotReady := replicaCluster.DeepCopy()
	replicaNotReadyPods := threePods()
	replicaNotReadyPods[0] = routingPod("c-1", rolePrimary, false)
	replicaSwitchover := routingCluster("c-1", "c-2")
	replicaSwitchover.Spec.Replica = replicaCluster.Spec.Replica

	tests := []struct {
		name    string
		cluster *mysqlv1alpha1.Cluster
		pods    []corev1.Pod
		want    []mysqlv1alpha1.PoolerServer
	}{
		{"healthy", routingCluster("c-1", "c-1"), threePods(), []mysqlv1alpha1.PoolerServer{
			srv(rp, "c-2", on, 1000), srv(rp, "c-3", on, 1000),
			srv(sr, "c-1", on, 1), srv(sr, "c-2", on, 1000), srv(sr, "c-3", on, 1000),
			srv(w, "c-1", on, 1),
		}},
		{"replica not ready", routingCluster("c-1", "c-1"), notReady, []mysqlv1alpha1.PoolerServer{
			srv(rp, "c-2", so, 1000), srv(rp, "c-3", on, 1000),
			srv(sr, "c-1", on, 1), srv(sr, "c-2", so, 1000), srv(sr, "c-3", on, 1000),
			srv(w, "c-1", on, 1),
		}},
		{"replica fenced", routingCluster("c-1", "c-1", "c-2"), threePods(), []mysqlv1alpha1.PoolerServer{
			srv(rp, "c-2", ha, 1000), srv(rp, "c-3", on, 1000),
			srv(sr, "c-1", on, 1), srv(sr, "c-2", ha, 1000), srv(sr, "c-3", on, 1000),
			srv(w, "c-1", on, 1),
		}},
		{"replica unroutable label", routingCluster("c-1", "c-1"), unroutable, []mysqlv1alpha1.PoolerServer{
			srv(rp, "c-2", on, 1000), srv(rp, "c-3", ha, 1000),
			srv(sr, "c-1", on, 1), srv(sr, "c-2", on, 1000), srv(sr, "c-3", ha, 1000),
			srv(w, "c-1", on, 1),
		}},
		{"replica deleting is gone", routingCluster("c-1", "c-1"), deleting, []mysqlv1alpha1.PoolerServer{
			srv(rp, "c-2", on, 1000),
			srv(sr, "c-1", on, 1), srv(sr, "c-2", on, 1000),
			srv(w, "c-1", on, 1),
		}},
		{"primary fenced but ready", routingCluster("c-1", "c-1", "c-1"), threePods(), []mysqlv1alpha1.PoolerServer{
			srv(rp, "c-2", on, 1000), srv(rp, "c-3", on, 1000),
			srv(sr, "c-2", on, 1000), srv(sr, "c-3", on, 1000),
			srv(w, "c-1", ha, 1),
		}},
		{"switchover in progress", routingCluster("c-1", "c-2"), threePods(), []mysqlv1alpha1.PoolerServer{
			srv(rp, "c-2", on, 1000), srv(rp, "c-3", on, 1000),
			srv(sr, "c-2", on, 1000), srv(sr, "c-3", on, 1000),
			srv(w, "c-1", ha, 1),
		}},
		{"former primary after failover", routingCluster("c-2", "c-2"), failedOver, []mysqlv1alpha1.PoolerServer{
			srv(rp, "c-1", on, 1000),
			srv(sr, "c-1", on, 1000), srv(sr, "c-2", on, 1),
			srv(w, "c-2", on, 1),
		}},
		{"primary not ready", routingCluster("c-1", "c-1"), []corev1.Pod{
			routingPod("c-1", rolePrimary, false), routingPod("c-2", roleReplica, true),
		}, []mysqlv1alpha1.PoolerServer{
			srv(rp, "c-2", on, 1000),
			srv(sr, "c-2", on, 1000),
			srv(w, "c-1", so, 1),
		}},
		{"replica cluster", replicaCluster, threePods(), []mysqlv1alpha1.PoolerServer{
			srv(rp, "c-2", on, 1000), srv(rp, "c-3", on, 1000),
			srv(sr, "c-1", on, 1), srv(sr, "c-2", on, 1000), srv(sr, "c-3", on, 1000),
		}},
		{"replica cluster primary fenced", fencedReplicaCluster, threePods(), []mysqlv1alpha1.PoolerServer{
			srv(rp, "c-2", on, 1000), srv(rp, "c-3", on, 1000),
			srv(sr, "c-2", on, 1000), srv(sr, "c-3", on, 1000),
		}},
		{"replica cluster primary not ready", replicaNotReady, replicaNotReadyPods, []mysqlv1alpha1.PoolerServer{
			srv(rp, "c-2", on, 1000), srv(rp, "c-3", on, 1000),
			srv(sr, "c-2", on, 1000), srv(sr, "c-3", on, 1000),
		}},
		{"replica cluster switchover", replicaSwitchover, threePods(), []mysqlv1alpha1.PoolerServer{
			srv(rp, "c-2", on, 1000), srv(rp, "c-3", on, 1000),
			srv(sr, "c-2", on, 1000), srv(sr, "c-3", on, 1000),
		}},
		{"group replication", grCluster, grPods, []mysqlv1alpha1.PoolerServer{
			srv(rp, "c-1", on, 1000), srv(rp, "c-3", on, 1000),
			srv(sr, "c-1", on, 1000), srv(sr, "c-2", on, 1), srv(sr, "c-3", on, 1000),
			srv(w, "c-2", on, 1),
		}},
		{"stale primary label", routingCluster("c-2", "c-2"), stalePods, []mysqlv1alpha1.PoolerServer{
			srv(rp, "c-3", on, 1000),
			srv(sr, "c-2", on, 1), srv(sr, "c-3", on, 1000),
			srv(w, "c-2", on, 1),
		}},
		{"no pods", routingCluster("c-1", "c-1"), nil, nil},
		{"empty current primary", routingCluster("", ""), []corev1.Pod{routingPod("c-2", roleReplica, true)},
			[]mysqlv1alpha1.PoolerServer{srv(rp, "c-2", on, 1000), srv(sr, "c-2", on, 1000)}},
		{"instance label fallback to pod name", routingCluster("c-1", "c-1"), noLabel, []mysqlv1alpha1.PoolerServer{
			srv(rp, "c-2", on, 1000), srv(rp, "c-3", on, 1000),
			srv(sr, "c-1", on, 1), srv(sr, "c-2", on, 1000), srv(sr, "c-3", on, 1000),
			srv(w, "c-1", on, 1),
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := computePoolerServers(tt.cluster, tt.pods)
			if len(got) != len(tt.want) {
				t.Fatalf("got %d servers, want %d:\ngot  %+v\nwant %+v", len(got), len(tt.want), got, tt.want)
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Errorf("server %d: got %+v, want %+v", i, got[i], tt.want[i])
				}
			}
		})
	}
}

func TestSwitchoverInProgress(t *testing.T) {
	if switchoverInProgress(routingCluster("c-1", "c-1")) {
		t.Error("equal primaries must not be a switchover")
	}
	if switchoverInProgress(routingCluster("c-1", "")) {
		t.Error("empty target must not be a switchover")
	}
	if !switchoverInProgress(routingCluster("c-1", "c-2")) {
		t.Error("differing primaries must be a switchover")
	}
}
