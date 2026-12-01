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
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
)

const (
	poolerMySQLPort     = 3306
	poolerReplicaWeight = 1000
	poolerWriterWeight  = 1
)

// switchoverInProgress reports whether the Cluster has chosen a new primary
// that has not been promoted yet.
func switchoverInProgress(cluster *mysqlv1alpha1.Cluster) bool {
	return cluster.Status.TargetPrimary != "" &&
		cluster.Status.TargetPrimary != cluster.Status.CurrentPrimary
}

// computePoolerServers returns the routing table for one Pooler, sorted by
// (hostgroup, instance). pods are the Cluster's instance Pods.
//
// The writer hostgroup lists status.currentPrimary only: ONLINE when its Pod is
// Ready, unfenced and no switchover is in progress and the Cluster is not a
// replica cluster; OFFLINE_HARD while fenced or being switched away from, so
// ProxySQL drops its backend connections; OFFLINE_SOFT when merely not Ready.
// A replica cluster has an empty writer hostgroup. The split-reader hostgroup
// carries the primary (weight 1) only while it is Ready, unfenced and not being
// switched away from, including in a replica cluster (where it is never in the
// writer hostgroup). Pods that are gone or being deleted are not listed.
func computePoolerServers(cluster *mysqlv1alpha1.Cluster, pods []corev1.Pod) []mysqlv1alpha1.PoolerServer {
	current := cluster.Status.CurrentPrimary
	switchover := switchoverInProgress(cluster)
	replicaCluster := cluster.IsReplica()

	var servers []mysqlv1alpha1.PoolerServer
	add := func(hostgroup, instance, namespace, state string, weight int32) {
		servers = append(servers, mysqlv1alpha1.PoolerServer{
			Hostgroup: hostgroup,
			Instance:  instance,
			Host:      fmt.Sprintf("%s.%s.svc", instance, namespace),
			Port:      poolerMySQLPort,
			State:     state,
			Weight:    weight,
		})
	}

	for i := range pods {
		pod := &pods[i]
		if pod.DeletionTimestamp != nil {
			continue
		}
		instance := pod.Labels[instanceLabel]
		if instance == "" {
			instance = pod.Name
		}
		fenced := slices.Contains(cluster.Status.FencedInstances, instance) ||
			pod.Labels[routableLabel] == routableFalse

		if instance == current {
			if replicaCluster {
				// Never the writer, but a Ready primary can still serve split reads.
				if !fenced && !switchover && podReady(pod) {
					add(mysqlv1alpha1.PoolerHostgroupSplitReader, instance, pod.Namespace,
						mysqlv1alpha1.PoolerServerOnline, poolerWriterWeight)
				}
				continue
			}
			switch {
			case fenced || switchover:
				add(mysqlv1alpha1.PoolerHostgroupWriter, instance, pod.Namespace,
					mysqlv1alpha1.PoolerServerOfflineHard, poolerWriterWeight)
			case !podReady(pod):
				add(mysqlv1alpha1.PoolerHostgroupWriter, instance, pod.Namespace,
					mysqlv1alpha1.PoolerServerOfflineSoft, poolerWriterWeight)
			default:
				add(mysqlv1alpha1.PoolerHostgroupWriter, instance, pod.Namespace,
					mysqlv1alpha1.PoolerServerOnline, poolerWriterWeight)
				add(mysqlv1alpha1.PoolerHostgroupSplitReader, instance, pod.Namespace,
					mysqlv1alpha1.PoolerServerOnline, poolerWriterWeight)
			}
			continue
		}

		if pod.Labels[roleLabel] != roleReplica {
			continue
		}
		state := mysqlv1alpha1.PoolerServerOnline
		switch {
		case fenced:
			state = mysqlv1alpha1.PoolerServerOfflineHard
		case !podReady(pod):
			state = mysqlv1alpha1.PoolerServerOfflineSoft
		}
		add(mysqlv1alpha1.PoolerHostgroupSplitReader, instance, pod.Namespace, state, poolerReplicaWeight)
		add(mysqlv1alpha1.PoolerHostgroupReplica, instance, pod.Namespace, state, poolerReplicaWeight)
	}

	slices.SortFunc(servers, func(a, b mysqlv1alpha1.PoolerServer) int {
		if c := strings.Compare(a.Hostgroup, b.Hostgroup); c != 0 {
			return c
		}
		return strings.Compare(a.Instance, b.Instance)
	})
	return servers
}
