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
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/pkg/pooler"
)

// poolerSyncUsersAnnotation is bumped on a Pooler when a DatabaseUser of its
// Cluster changes; the in-pod manager watches its Pooler and syncs users early.
const poolerSyncUsersAnnotation = pooler.SyncUsersAnnotation

// poolerClusterIndex indexes Poolers by the Cluster they front.
const poolerClusterIndex = ".spec.cluster.name"

// Condition reasons of a Pooler.
const (
	poolerReasonWriterOnline         = "PrimaryOnline"
	poolerReasonReplicaCluster       = "ReplicaCluster"
	poolerReasonSwitchoverInProgress = "SwitchoverInProgress"
	poolerReasonNoPrimary            = "NoPrimary"
	poolerReasonUsersSynced          = "Synced"
	poolerReasonUsersSyncFailed      = "SyncFailed"
	poolerReasonRoutingApplied       = "Applied"
	poolerReasonRoutingPending       = "Pending"
	poolerReasonReady                = "Ready"
	poolerReasonPodsNotReady         = "PodsNotReady"
	poolerReasonRoutingNotApplied    = "RoutingPending"
	poolerReasonUsersNotSynced       = "UsersNotSynced"
)

// poolerUsersFetchInterval is the least time between two /pooler/users reads
// for one Pooler, unless its sync-users annotation changed.
const poolerUsersFetchInterval = 30 * time.Second

// poolerClusterName is the index function of poolerClusterIndex.
func poolerClusterName(obj client.Object) []string {
	p, ok := obj.(*mysqlv1alpha1.Pooler)
	if !ok || p.Spec.Cluster.Name == "" {
		return nil
	}
	return []string{p.Spec.Cluster.Name}
}

// poolerAppliedProbes bounds the concurrent /applied reads of one reconcile.
const poolerAppliedProbes = 8

// patchPoolerRouting computes the routing table and the WriterAvailable
// condition from the Cluster and its Pods, and writes them when they changed.
// It reads only the API server, so a routing change is never held back by a
// slow primary or pooler pod.
func (r *PoolerReconciler) patchPoolerRouting(
	ctx context.Context, p *mysqlv1alpha1.Pooler, cluster *mysqlv1alpha1.Cluster,
) error {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(cluster.Namespace),
		client.MatchingLabels{clusterLabel: cluster.Name}); err != nil {
		return err
	}
	before := p.DeepCopy()
	p.Status.Servers = computePoolerServers(cluster, pods.Items)
	r.setPoolerCondition(p, writerAvailableCondition(cluster, p.Status.Servers))
	if apiequality.Semantic.DeepEqual(before.Status, p.Status) {
		return nil
	}
	return r.Status().Patch(ctx, p, client.MergeFrom(before))
}

// updatePoolerStatus computes the skipped users, the pod counts and the
// remaining conditions against the routing patchPoolerRouting wrote, and
// writes the status when it changed. It reports whether some ready pod runs a
// stale routing (not merely: no pod is ready).
func (r *PoolerReconciler) updatePoolerStatus(
	ctx context.Context, control PoolerControlClient, p *mysqlv1alpha1.Pooler, cluster *mysqlv1alpha1.Cluster,
) (routingStale bool, err error) {
	before := p.DeepCopy()
	status := &p.Status

	r.syncSkippedUsers(ctx, control, p, cluster)

	deploy := &appsv1.Deployment{}
	err = r.Get(ctx, types.NamespacedName{Namespace: p.Namespace, Name: p.Name}, deploy)
	if err != nil && !apierrors.IsNotFound(err) {
		return false, err
	}
	status.Instances = deploy.Status.Replicas
	status.ReadyInstances = deploy.Status.ReadyReplicas

	routing, behind, err := r.routingAppliedCondition(ctx, control, p)
	if err != nil {
		return false, err
	}
	r.setPoolerCondition(p, routing)

	desired := poolerInstances(p)
	switch {
	case status.ReadyInstances < desired:
		r.setPoolerCondition(p, metav1.Condition{
			Type: mysqlv1alpha1.PoolerConditionReady, Status: metav1.ConditionFalse, Reason: poolerReasonPodsNotReady,
			Message: fmt.Sprintf("%d of %d pooler pods ready", status.ReadyInstances, desired),
		})
	case routing.Status != metav1.ConditionTrue:
		r.setPoolerCondition(p, metav1.Condition{
			Type: mysqlv1alpha1.PoolerConditionReady, Status: metav1.ConditionFalse, Reason: poolerReasonRoutingNotApplied,
			Message: "Waiting for every ready pooler pod to apply the routing",
		})
	case !meta.IsStatusConditionTrue(status.Conditions, mysqlv1alpha1.PoolerConditionUsersSynced):
		r.setPoolerCondition(p, metav1.Condition{
			Type: mysqlv1alpha1.PoolerConditionReady, Status: metav1.ConditionFalse, Reason: poolerReasonUsersNotSynced,
			Message: "The last read of the Cluster's accounts did not succeed",
		})
	default:
		r.setPoolerCondition(p, metav1.Condition{
			Type: mysqlv1alpha1.PoolerConditionReady, Status: metav1.ConditionTrue, Reason: poolerReasonReady,
			Message: fmt.Sprintf("%d pooler pods ready and running the current routing", status.ReadyInstances),
		})
	}

	routingStale = behind > 0
	if apiequality.Semantic.DeepEqual(before.Status, p.Status) {
		return routingStale, nil
	}
	return routingStale, r.Status().Patch(ctx, p, client.MergeFrom(before))
}

// setPoolerCondition sets a condition with the Pooler's generation.
func (r *PoolerReconciler) setPoolerCondition(p *mysqlv1alpha1.Pooler, cond metav1.Condition) {
	cond.ObservedGeneration = p.Generation
	meta.SetStatusCondition(&p.Status.Conditions, cond)
}

// writerAvailableCondition reports whether the writer hostgroup has an ONLINE
// server, and why not.
func writerAvailableCondition(cluster *mysqlv1alpha1.Cluster, servers []mysqlv1alpha1.PoolerServer) metav1.Condition {
	cond := metav1.Condition{Type: mysqlv1alpha1.PoolerConditionWriterAvailable, Status: metav1.ConditionFalse}
	for _, s := range servers {
		if s.Hostgroup == mysqlv1alpha1.PoolerHostgroupWriter && s.State == mysqlv1alpha1.PoolerServerOnline {
			cond.Status = metav1.ConditionTrue
			cond.Reason = poolerReasonWriterOnline
			cond.Message = fmt.Sprintf("Primary %s is ONLINE in the writer hostgroup", s.Instance)
			return cond
		}
	}
	switch {
	case cluster.IsReplica():
		cond.Reason = poolerReasonReplicaCluster
		cond.Message = "The Cluster is a replica cluster; writes are not routed"
	// A new Cluster sets targetPrimary before it has a current primary; that
	// is a bootstrap, not a switchover.
	case cluster.Status.CurrentPrimary != "" && switchoverInProgress(cluster):
		cond.Reason = poolerReasonSwitchoverInProgress
		cond.Message = fmt.Sprintf("Switchover from %s to %s in progress",
			cluster.Status.CurrentPrimary, cluster.Status.TargetPrimary)
	default:
		cond.Reason = poolerReasonNoPrimary
		cond.Message = "No ready, unfenced primary"
	}
	return cond
}

// syncSkippedUsers fetches the accounts the pooler cannot proxy from the
// primary, with the operator's identity. The response also carries the
// proxied users and their password hashes: they are dropped here and never
// logged, stored or reported. On failure the previous skipped list is kept.
//
// It reads at most once per poolerUsersFetchInterval per Pooler (instance Pod
// events would otherwise hit the primary on every reconcile), except when the
// sync-users annotation changed since the last read. In between, the status
// keeps the last result.
func (r *PoolerReconciler) syncSkippedUsers(
	ctx context.Context, control PoolerControlClient, p *mysqlv1alpha1.Pooler, cluster *mysqlv1alpha1.Cluster,
) {
	primary := cluster.Status.CurrentPrimary
	if primary == "" {
		r.setPoolerCondition(p, metav1.Condition{
			Type: mysqlv1alpha1.PoolerConditionUsersSynced, Status: metav1.ConditionFalse,
			Reason: poolerReasonNoPrimary, Message: "The Cluster has no primary to read accounts from",
		})
		return
	}
	if !r.usersFetchDue(p) {
		return
	}
	resp, err := control.ListPoolerUsers(ctx, cluster, primary)
	if err != nil {
		r.setPoolerCondition(p, metav1.Condition{
			Type: mysqlv1alpha1.PoolerConditionUsersSynced, Status: metav1.ConditionFalse,
			Reason:  poolerReasonUsersSyncFailed,
			Message: fmt.Sprintf("Could not list accounts on %s: %v", primary, err),
		})
		return
	}
	// Drop the proxied users (and their hashes) before anything else.
	clear(resp.Users)
	resp.Users = nil

	var skipped []mysqlv1alpha1.PoolerSkippedUser
	for _, s := range resp.Skipped {
		skipped = append(skipped, mysqlv1alpha1.PoolerSkippedUser{Name: s.Name, Host: s.Host, Reason: s.Reason})
	}
	p.Status.SkippedUsers = skipped
	r.setPoolerCondition(p, metav1.Condition{
		Type: mysqlv1alpha1.PoolerConditionUsersSynced, Status: metav1.ConditionTrue,
		Reason:  poolerReasonUsersSynced,
		Message: fmt.Sprintf("Read accounts from %s; %d skipped", primary, len(skipped)),
	})
}

// routingAppliedCondition asks every ready pooler pod, concurrently, which
// routing it runs and compares it with the hash of status.servers and the
// spec. A pod that cannot be reached counts as behind. It also returns how
// many ready pods are behind.
func (r *PoolerReconciler) routingAppliedCondition(
	ctx context.Context, control PoolerControlClient, p *mysqlv1alpha1.Pooler,
) (metav1.Condition, int, error) {
	cond := metav1.Condition{Type: mysqlv1alpha1.PoolerConditionRoutingApplied}
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(p.Namespace), client.MatchingLabels(poolerSelector(p))); err != nil {
		return cond, 0, err
	}
	want := pooler.RoutingHash(p.Status.Servers, &p.Spec)
	ready := 0
	var (
		mu     sync.Mutex
		behind []string
		wg     sync.WaitGroup
	)
	sem := make(chan struct{}, poolerAppliedProbes)
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.DeletionTimestamp != nil || !podReady(pod) || pod.Status.PodIP == "" {
			continue
		}
		ready++
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			applied, err := control.PoolerApplied(ctx, pod.Status.PodIP)
			if err != nil {
				logf.FromContext(ctx).V(1).Info("Could not read the applied routing of a pooler pod",
					"pod", pod.Name, "error", err.Error())
			}
			if err != nil || applied != want {
				mu.Lock()
				behind = append(behind, pod.Name)
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	slices.Sort(behind)
	switch {
	case len(behind) > 0:
		cond.Status = metav1.ConditionFalse
		cond.Reason = poolerReasonRoutingPending
		cond.Message = "Pooler pods not running the current routing: " + strings.Join(behind, ", ")
	case ready == 0 && poolerInstances(p) > 0:
		cond.Status = metav1.ConditionFalse
		cond.Reason = poolerReasonRoutingPending
		cond.Message = "No ready pooler pod"
	default:
		cond.Status = metav1.ConditionTrue
		cond.Reason = poolerReasonRoutingApplied
		cond.Message = fmt.Sprintf("%d ready pooler pods run the current routing", ready)
	}
	return cond, len(behind), nil
}

// usersFetchDue reports whether the Pooler's skipped users should be read now,
// and if so records the read.
func (r *PoolerReconciler) usersFetchDue(p *mysqlv1alpha1.Pooler) bool {
	annotation := p.Annotations[poolerSyncUsersAnnotation]
	now := r.clock()
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	if last, ok := r.usersFetched[p.UID]; ok && last.annotation == annotation &&
		now.Sub(last.at) < poolerUsersFetchInterval {
		return false
	}
	if r.usersFetched == nil {
		r.usersFetched = map[types.UID]poolerUsersFetch{}
	}
	r.usersFetched[p.UID] = poolerUsersFetch{pooler: client.ObjectKeyFromObject(p), at: now, annotation: annotation}
	return true
}

// poolersOfCluster lists the Poolers in namespace that front cluster.
func (r *PoolerReconciler) poolersOfCluster(ctx context.Context, namespace, cluster string) []mysqlv1alpha1.Pooler {
	list := &mysqlv1alpha1.PoolerList{}
	if err := r.List(ctx, list, client.InNamespace(namespace),
		client.MatchingFields{poolerClusterIndex: cluster}); err != nil {
		logf.FromContext(ctx).Error(err, "Could not list Poolers of Cluster", "cluster", cluster)
		return nil
	}
	return list.Items
}

func poolerRequests(poolers []mysqlv1alpha1.Pooler) []reconcile.Request {
	reqs := make([]reconcile.Request, 0, len(poolers))
	for i := range poolers {
		reqs = append(reqs, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&poolers[i])})
	}
	return reqs
}

// poolersForCluster maps a Cluster event to its Poolers, so a Pooler marked
// ClusterNotFound recovers when its Cluster appears and routing follows the
// primary.
func (r *PoolerReconciler) poolersForCluster(ctx context.Context, obj client.Object) []reconcile.Request {
	return poolerRequests(r.poolersOfCluster(ctx, obj.GetNamespace(), obj.GetName()))
}

// poolersForPod maps an instance Pod event to the Poolers of its Cluster.
func (r *PoolerReconciler) poolersForPod(ctx context.Context, obj client.Object) []reconcile.Request {
	cluster := obj.GetLabels()[clusterLabel]
	if cluster == "" {
		return nil
	}
	return poolerRequests(r.poolersOfCluster(ctx, obj.GetNamespace(), cluster))
}

// annotatePoolersForDatabaseUser bumps poolerSyncUsersAnnotation on the
// Poolers of a DatabaseUser's Cluster to its resourceVersion, so their pods
// sync users now instead of at the next tick. It enqueues nothing itself: the
// annotation change is a Pooler event.
func (r *PoolerReconciler) annotatePoolersForDatabaseUser(ctx context.Context, obj client.Object) []reconcile.Request {
	du, ok := obj.(*mysqlv1alpha1.DatabaseUser)
	if !ok {
		return nil
	}
	for _, p := range r.poolersOfCluster(ctx, du.Namespace, du.Spec.Cluster.Name) {
		if p.Annotations[poolerSyncUsersAnnotation] == du.ResourceVersion {
			continue
		}
		before := p.DeepCopy()
		if p.Annotations == nil {
			p.Annotations = map[string]string{}
		}
		p.Annotations[poolerSyncUsersAnnotation] = du.ResourceVersion
		if err := r.Patch(ctx, &p, client.MergeFrom(before)); err != nil && !apierrors.IsNotFound(err) {
			logf.FromContext(ctx).Error(err, "Could not annotate Pooler for a user sync", "pooler", p.Name)
		}
	}
	return nil
}
