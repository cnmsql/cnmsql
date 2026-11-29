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

package async

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/internal/controller/topology"
	"github.com/cnmsql/cnmsql/pkg/engine"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/replication"
)

// fencingAnnotation is the user-owned Pod annotation that fences an instance
// (the cluster controller's constant of the same name).
const fencingAnnotation = "cnmsql.cnmsql.co/fencing"

// ReconcileFailover fences an unreachable async primary and selects the safest
// replica after the configured delay and primary Lease have expired.
func (r *Reconciler) ReconcileFailover(
	ctx context.Context,
	cluster *mysqlv1alpha1.Cluster,
	request topology.FailoverRequest,
) (topology.FailoverResult, error) {
	observed := request.Observed
	if cluster.Status.CurrentPrimary == "" || observed.PrimaryName == "" || request.Instances < 2 {
		return topology.FailoverResult{}, nil
	}
	if PrimaryHealthy(observed) {
		return topology.FailoverResult{}, r.recordPrimaryHealthy(ctx, cluster)
	}

	// A primary whose Pod carries the fencing annotation but whose fence the
	// operator has not acknowledged yet (not in status.fencedInstances) is being
	// taken down deliberately, not failing. Failing over in that window — one
	// missed status poll or a primary Lease between renewals is enough, and
	// failoverDelay defaults to zero — would delete the annotated Pod, and the
	// recreated Pod loses the annotation, so the fence could never be
	// acknowledged and whatever requested it would wait forever. Decline
	// instead: the pass runs on, patchStatus records the fence, the in-Pod
	// reconciler stops mysqld, and the next pass sees a genuinely stopped
	// primary. Once the fence is acknowledged the failover path proceeds as
	// designed, and leaves the fenced Pod in place (see fenceInstancePod).
	if slices.Contains(observed.Fenced, observed.PrimaryName) &&
		!slices.Contains(cluster.Status.FencedInstances, observed.PrimaryName) {
		logf.FromContext(ctx).Info("Primary is fenced but the fence is not acknowledged yet; deferring failover",
			"instance", observed.PrimaryName)
		return topology.FailoverResult{}, nil
	}

	// A planned switchover owns the primary change while one is in flight. The
	// demote step of a switchover makes the old primary look exactly like a
	// failed one — read-only, reporting a replica role, lease released — and it
	// is the promotion machinery, not an emergency, that hands the role to the
	// target. Failover firing in that window stamps an emergency FailingOver
	// over a planned handoff (a node drain produces this reliably). Defer while
	// the handoff is moving: the target is a fit replica, holds the primary
	// lease it acquired to promote itself, or has already promoted and is only
	// waiting for status.currentPrimary to catch up.
	knownDiverged := append(slices.Clone(observed.Diverged), cluster.Status.DivergedInstances...)
	// The lease tells the "target is promoting" state apart when its own status
	// cannot: mid-Promote the target reports not-ready with a stopped or
	// unconfigured replica state, which validateSwitchoverTarget reads as an
	// unfit target. The lease is bounded by maxSwitchoverDelay measured from
	// targetPrimaryTimestamp: a promotion that fails after resetting its
	// replica metadata retries (and renews the lease) forever, and failing over
	// is the recovery there — once targetPrimary moves away, the stuck instance
	// goes down the follow path.
	targetHoldsLease, err := r.targetHoldsPromotionLease(ctx, cluster, knownDiverged)
	if err != nil {
		return topology.FailoverResult{Handled: true}, err
	}
	if switchoverInFlight(cluster, observed, knownDiverged, targetHoldsLease) {
		return topology.FailoverResult{}, nil
	}
	// What the guard above judged, for confirmFailoverDecision: later status
	// patches in this pass copy the live status back over cluster.Status.
	decided := primaryRoles{current: cluster.Status.CurrentPrimary, target: cluster.Status.TargetPrimary}

	// spec.enableFailover=false fences the whole emergency path: whoever holds
	// the primary role keeps it. The refusal must not claim the pass (see the
	// cooldown block below for why), so the rest of the reconcile can still
	// recreate the failed primary's Pod and it can recover in place. The gate
	// sits after the deferrals above — a fence being acknowledged or a planned
	// handoff in flight is not a Blocked incident — and before the failing
	// marker is stamped, because there is no failoverDelay countdown to run.
	if !cluster.EnableFailover() {
		reason := fmt.Sprintf(
			"Cannot fail over from %s: failover is disabled (spec.enableFailover is false); "+
				"the failed primary must recover in place or the role must move by manual switchover",
			observed.PrimaryName)
		return topology.FailoverResult{
			Handled: false,
			Phase: &topology.OperationPhase{
				Phase:       topology.PhaseBlocked,
				Reason:      reason,
				Progressing: true,
			},
		}, nil
	}

	failingSince, err := r.recordPrimaryFailing(ctx, cluster)
	if err != nil {
		return topology.FailoverResult{Handled: true}, err
	}
	delay := time.Duration(cluster.Spec.FailoverDelay) * time.Second
	if cluster.Spec.InPlaceInstanceManagerUpdates && r.operatorHash != "" {
		if stale, ok := isInstanceHashStale(cluster, observed.PrimaryName, r.operatorHash); ok && stale {
			logf.FromContext(ctx).Info("Primary is unreachable but its manager hash is stale; extending failover grace for in-place upgrade",
				"instance", observed.PrimaryName)
			delay = max(delay, 30*time.Second)
		}
	}
	if primary, ok := observed.Instances[observed.PrimaryName]; ok && primary.InPlaceUpgrading {
		logf.FromContext(ctx).Info("Primary is undergoing an in-place manager upgrade; extending failover grace",
			"instance", observed.PrimaryName)
		delay = max(delay, 30*time.Second)
	}
	if remaining := delay - time.Since(failingSince); remaining > 0 {
		reason := fmt.Sprintf("Primary %s unreachable; waiting %s before failover", observed.PrimaryName, remaining.Round(time.Second))
		return phaseResult(remaining, topology.PhaseDegraded, reason), nil
	}
	// Anti-flapping: refuse to chain a second failover onto a recent one. Blocked
	// rather than Degraded, and deliberately not Handled, so the pass continues to
	// instance provisioning: recreating the failed primary's Pod is how a primary
	// that is failing intermittently gets to recover in place, which is the whole
	// point of declining to replace it.
	if remaining := topology.FailoverCooldownRemaining(cluster); remaining > 0 {
		reason := fmt.Sprintf(
			"Cannot fail over from %s: the last primary promotion is too recent to fail over again; "+
				"minTimeBetweenFailovers (%s) allows the next one in %s",
			observed.PrimaryName, cluster.MinTimeBetweenFailovers(), remaining.Round(time.Second))
		return topology.FailoverResult{
			Handled: false,
			Phase: &topology.OperationPhase{
				Phase:       topology.PhaseBlocked,
				Reason:      reason,
				Progressing: true,
			},
		}, nil
	}

	eng, err := engine.ForFlavor(engine.Flavor(cluster.ResolvedFlavor()))
	if err != nil {
		return topology.FailoverResult{}, fmt.Errorf("unknown engine flavor %q", cluster.ResolvedFlavor())
	}
	elected := SelectFailoverCandidate(Election{
		Observed:              observed,
		KnownDiverged:         knownDiverged,
		GTID:                  eng.GTID(),
		MaxTransactionsBehind: maxTransactionsBehind(cluster),
		Preferred:             cluster.PreferredPrimary(),
		// The primary is unreachable by now, so its live position is unreadable and
		// the last persisted snapshot is all there is to measure the gap against.
		ReferenceGTID:     cluster.Status.GTIDExecutedByInstance[observed.PrimaryName],
		ArchiveCovered:    archiveCovered(cluster),
		MaxReplicationLag: cluster.MaxReplicationLag(),
		PrimaryDownFor:    time.Since(failingSince),
		Disowned:          disownedSet(engine.Flavor(cluster.ResolvedFlavor()), request.DisownedGTIDs),
	})
	candidate := elected.Name
	if candidate == "" {
		if !hasObservedReplica(observed) {
			return topology.FailoverResult{}, nil
		}
		blockReason := fmt.Sprintf("Cannot fail over from %s: %s", observed.PrimaryName, elected.Reason)
		// Failover is blocked, but must not prevent the reconciler from
		// recreating the former primary Pod. Setting phase to Blocked
		// surfaces the reason while returning Handled=false lets the
		// reconciler fall through to instance provisioning.
		return topology.FailoverResult{
			Handled: false,
			Phase: &topology.OperationPhase{
				Phase:       topology.PhaseBlocked,
				Reason:      blockReason,
				Progressing: true,
			},
		}, nil
	}

	if wait, err := r.holdBeforeFence(ctx, cluster, observed.PrimaryName, decided); wait != nil || err != nil {
		return ptr.Deref(wait, topology.FailoverResult{Handled: true}), err
	}
	if err := r.fenceInstancePod(ctx, cluster, observed.PrimaryName); err != nil {
		return topology.FailoverResult{Handled: true}, fmt.Errorf("fence old primary %s: %w", observed.PrimaryName, err)
	}

	logf.FromContext(ctx).Info("Failing over primary",
		"from", observed.PrimaryName, "to", candidate, "transactionsBehind", elected.TransactionsBehind,
		"reason", primaryUnhealthyReason(observed))
	message := fmt.Sprintf("Failing over from %s to %s", observed.PrimaryName, candidate)
	if elected.TransactionsBehind > 0 {
		message += fmt.Sprintf(", which is %d transactions behind it", elected.TransactionsBehind)
		if elected.TimeBehind != nil {
			message += fmt.Sprintf(" (%s of writes)", elected.TimeBehind.Round(time.Second))
		}
	}
	now := metav1.Now()
	if err := topology.PatchClusterStatus(ctx, r.client, cluster, func(status *mysqlv1alpha1.ClusterStatus) {
		status.TargetPrimary = candidate
		status.TargetPrimaryTimestamp = &now
		status.PrimaryFailingSince = nil
		// The promoted instance has its own health to prove: it has been healthy for
		// no time at all until it is observed to be, which is what stops a cluster
		// whose primaries keep dying from settling and failing over again.
		status.PrimaryHealthySince = nil
		status.LastFailoverTimestamp = &now
		status.Phase = topology.PhaseFailingOver
		status.PhaseReason = message
	}); err != nil {
		return topology.FailoverResult{Handled: true}, err
	}
	if r.recorder != nil {
		r.recorder.Event(cluster, corev1.EventTypeWarning, topology.PhaseFailingOver, message)
	}
	return topology.FailoverResult{Handled: true, RequeueAfter: request.ProvisioningRetry}, nil
}

// targetHoldsPromotionLease reports whether an in-flight switchover request's
// target currently holds the primary Lease — the operator-visible proof the
// promotion machinery is working on the handoff, covering the mid-Promote
// window the target's own status cannot (it reports not-ready with a stopped
// or unconfigured replica state while promoting). The signal is bounded by
// maxSwitchoverDelay measured from targetPrimaryTimestamp: a promotion that
// fails after resetting its replica metadata retries and renews the lease
// forever, and the timestamp bound is what ends the wait there.
func (r *Reconciler) targetHoldsPromotionLease(
	ctx context.Context,
	cluster *mysqlv1alpha1.Cluster,
	knownDiverged []string,
) (bool, error) {
	target := cluster.Status.TargetPrimary
	if target == "" || target == cluster.Status.CurrentPrimary || slices.Contains(knownDiverged, target) {
		return false, nil
	}
	lease, err := r.PrimaryLeaseStatus(ctx, cluster, target)
	if err != nil {
		return false, err
	}
	if !lease.Held {
		return false, nil
	}
	return !switchoverOverdue(cluster), nil
}

// switchoverOverdue reports whether the switchover request has outlived
// maxSwitchoverDelay, measured from targetPrimaryTimestamp. It bounds every
// deferral that rests on the target still being on its way to promotion.
func switchoverOverdue(cluster *mysqlv1alpha1.Cluster) bool {
	maxDelay := time.Duration(cluster.Spec.MaxSwitchoverDelay) * time.Second
	return maxDelay > 0 && cluster.Status.TargetPrimaryTimestamp != nil &&
		time.Since(cluster.Status.TargetPrimaryTimestamp.Time) > maxDelay
}

// switchoverInFlight reports whether a planned switchover is being driven to a
// fit target, covering every state the handoff passes through:
//
//   - a healthy replica awaiting promotion (validateSwitchoverTarget passes),
//   - the target mid-Promote: the in-Pod reconciler has stopped its replication
//     (or reset it) but has not flipped the role yet, so the manager reports a
//     replica with its threads down — or an unknown role with no replication at
//     all — and readiness, which folds replication health in, reports false
//     through the whole window. The primary Lease the target acquires right
//     before Promote is the only operator-visible signal in that state, so the
//     caller passes whether the target holds it (targetHoldsLease),
//   - the target draining its relay log before it takes the lease: a drained
//     primary shuts down as soon as it is demoted, so the target's IO thread
//     loses its source and readiness fails, while its SQL thread still applies
//     what it received. It promotes itself once caught up, so a replica whose
//     SQL thread runs is still on its way, bounded by maxSwitchoverDelay,
//   - the target already promoted, waiting for status.currentPrimary to catch
//     up (ready and reporting primary).
//
// A diverged target is never in flight — the in-Pod reconciler refuses to
// promote it, so deferring would strand the cluster with no writable primary
// and the failover path must keep ownership (and refuse loudly when no safe
// replica exists). A target that reports none of the shapes above — gone, not
// ready, no lease — reopens the failover path for the same reason: the
// switchover cannot complete without it.
//
// The lease signal is bounded by maxSwitchoverDelay in the caller: a promotion
// that fails before resetting its replica metadata wedges the target behind
// its own stopped SQL thread, which stops the lease renewals and reopens this
// path within the lease duration; a promotion that fails after the reset
// retries and renews the lease forever, and the timestamp bound is what ends
// the wait there. Clusters with the primary lease disabled keep the
// pre-existing gap: nothing distinguishes their mid-Promote instant from an
// unfit target, and failover may fire in it.
func switchoverInFlight(
	cluster *mysqlv1alpha1.Cluster,
	observed topology.FailoverState,
	knownDiverged []string,
	targetHoldsLease bool,
) bool {
	target := cluster.Status.TargetPrimary
	if target == "" || target == cluster.Status.CurrentPrimary {
		return false
	}
	if slices.Contains(knownDiverged, target) {
		return false
	}
	if validateSwitchoverTarget(observed, target) == nil {
		return true
	}
	if targetHoldsLease {
		return true
	}
	status, ok := observed.Instances[target]
	if !ok {
		return false
	}
	if status.Ready && status.Primary {
		return true
	}
	return status.Replica && status.SQLRunning && !switchoverOverdue(cluster)
}

// maxTransactionsBehind returns the configured promotion bound, or nil when the
// cluster sets no failover policy.
func maxTransactionsBehind(cluster *mysqlv1alpha1.Cluster) *int64 {
	if cluster.Spec.FailoverPolicy == nil {
		return nil
	}
	return cluster.Spec.FailoverPolicy.MaxTransactionsBehind
}

// primaryUnhealthyReason explains what made the primary fail PrimaryHealthy, so
// the failover log line records the trigger and not just the action. A primary
// whose status the instance manager cannot deliver, a Pod that is not ready, a
// Pod on its way out, and an instance that stopped acting as primary are
// different incidents with different runbooks.
func primaryUnhealthyReason(observed topology.FailoverState) string {
	status, ok := observed.Instances[observed.PrimaryName]
	if !ok {
		return "instance manager status is unreachable"
	}
	if slices.Contains(observed.Terminating, observed.PrimaryName) {
		return "pod is terminating"
	}
	if !status.Ready {
		return "pod is not ready"
	}
	if !status.Primary {
		return fmt.Sprintf("instance reports role %s, not primary", status.Role)
	}
	return "primary is unhealthy"
}

func phaseResult(requeueAfter time.Duration, phase, reason string) topology.FailoverResult {
	return topology.FailoverResult{
		Handled:      true,
		RequeueAfter: requeueAfter,
		Phase: &topology.OperationPhase{
			Phase:       phase,
			Reason:      reason,
			Progressing: true,
		},
	}
}

// holdBeforeFence runs the last checks before the failover fences the old
// primary: its lease must have lapsed, and the decision must still hold
// against the live Cluster (see confirmFailoverDecision). A non-nil result is
// the pass's answer while either holds the failover back.
func (r *Reconciler) holdBeforeFence(
	ctx context.Context,
	cluster *mysqlv1alpha1.Cluster,
	primary string,
	decided primaryRoles,
) (*topology.FailoverResult, error) {
	lease, err := r.PrimaryLeaseStatus(ctx, cluster, primary)
	if err != nil {
		return nil, err
	}
	if lease.Held {
		reason := fmt.Sprintf("Primary lease still held by %s; waiting for expiry", primary)
		return new(phaseResult(lease.RetryAfter, topology.PhaseDegraded, reason)), nil
	}
	moved, err := r.confirmFailoverDecision(ctx, cluster, decided)
	if err != nil || !moved {
		return nil, err
	}
	return &topology.FailoverResult{Handled: true, RequeueAfter: time.Second}, nil
}

// primaryRoles is the primary role a failover decision was made against.
type primaryRoles struct{ current, target string }

// confirmFailoverDecision re-reads the Cluster past the cache before the
// failover fences the primary, and reports whether the primary change it was
// about to start has already been claimed.
//
// Every guard above judged the Cluster the reconcile read from the informer
// cache, and that copy can trail a status write the previous pass made. A node
// drain hits that window reliably: the drain-switchover pass records
// targetPrimary while the primary is still up, the kubelet stops the primary a
// moment later, and the next pass sees an unreachable primary on a Cluster
// whose targetPrimary has not reached the cache yet, so switchoverInFlight
// cannot see the handoff and an emergency failover lands on top of it.
//
// A primary role that moved since the read means some other pass owns the
// change. The live status is copied over and the pass yields; the next one
// decides from a cache that has caught up.
func (r *Reconciler) confirmFailoverDecision(
	ctx context.Context,
	cluster *mysqlv1alpha1.Cluster,
	decided primaryRoles,
) (bool, error) {
	reader := client.Reader(r.client)
	if r.apiReader != nil {
		reader = r.apiReader
	}
	live := &mysqlv1alpha1.Cluster{}
	if err := reader.Get(ctx, client.ObjectKeyFromObject(cluster), live); err != nil {
		return false, err
	}
	if live.Status.TargetPrimary == decided.target && live.Status.CurrentPrimary == decided.current {
		return false, nil
	}
	logf.FromContext(ctx).Info("Primary change started since the Cluster was read; deferring failover",
		"currentPrimary", live.Status.CurrentPrimary, "targetPrimary", live.Status.TargetPrimary)
	live.Status.DeepCopyInto(&cluster.Status)
	return true, nil
}

func (r *Reconciler) fenceInstancePod(ctx context.Context, cluster *mysqlv1alpha1.Cluster, name string) error {
	pod := &corev1.Pod{}
	if err := r.client.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: name}, pod); err != nil {
		return client.IgnoreNotFound(err)
	}
	if pod.DeletionTimestamp != nil {
		return nil
	}
	// A manually fenced instance whose fence the operator acknowledged has
	// already been taken down by the in-Pod reconciler: mysqld stopped, lease
	// released. Deleting its Pod would add nothing but would drop the fencing
	// annotation with it, and the recreated Pod would rejoin as if the fence
	// had been lifted.
	if pod.Annotations[fencingAnnotation] == "true" && slices.Contains(cluster.Status.FencedInstances, name) {
		logf.FromContext(ctx).Info("Keeping the fenced primary's Pod; the fence already stopped it", "instance", name)
		return nil
	}
	return client.IgnoreNotFound(r.client.Delete(ctx, pod))
}

func (r *Reconciler) recordPrimaryFailing(ctx context.Context, cluster *mysqlv1alpha1.Cluster) (time.Time, error) {
	if existing := cluster.Status.PrimaryFailingSince; existing != nil {
		return existing.Time, nil
	}
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	if err := topology.PatchClusterStatus(ctx, r.client, cluster, func(status *mysqlv1alpha1.ClusterStatus) {
		status.PrimaryFailingSince = &now
	}); err != nil {
		return time.Time{}, err
	}
	return now.Time, nil
}

// recordPrimaryHealthy clears the failing marker and stamps the start of the
// primary's current healthy stretch, which is what primaryStabilityWindow is
// measured against.
//
// Recovering from a failing stretch starts a new one, so the stamp moves forward
// every time the primary drops out and comes back. That is what denies a flapping
// primary the uninterrupted health it needs to settle, and it is why the stamp is
// rewritten on recovery rather than only when it is missing.
func (r *Reconciler) recordPrimaryHealthy(ctx context.Context, cluster *mysqlv1alpha1.Cluster) error {
	recovered := cluster.Status.PrimaryFailingSince != nil
	if !recovered && cluster.Status.PrimaryHealthySince != nil {
		return nil
	}
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	return topology.PatchClusterStatus(ctx, r.client, cluster, func(status *mysqlv1alpha1.ClusterStatus) {
		status.PrimaryFailingSince = nil
		status.PrimaryHealthySince = &now
	})
}

func isInstanceHashStale(cluster *mysqlv1alpha1.Cluster, name, operatorHash string) (bool, bool) {
	hash, ok := cluster.Status.ExecutableHashByInstance[name]
	if !ok {
		return false, false
	}
	return hash != "" && hash != operatorHash, true
}

// PrimaryHealthy reports whether the expected primary is reachable, ready, and
// still acting as primary.
func PrimaryHealthy(observed topology.FailoverState) bool {
	status, ok := observed.Instances[observed.PrimaryName]
	return ok && status.Ready && status.Primary
}

// hasObservedReplica distinguishes an established replica set from one that is
// still being provisioned.
func hasObservedReplica(observed topology.FailoverState) bool {
	for name := range observed.Instances {
		if name != observed.PrimaryName {
			return true
		}
	}
	return false
}

// FailoverCandidate is the outcome of an election.
type FailoverCandidate struct {
	// Name is the elected replica, empty when none could be chosen.
	Name string
	// TransactionsBehind is how many transactions Name is missing relative to the
	// most advanced reachable replica. Zero when it holds everything the surviving
	// replicas still have between them, which is the best that can be known once
	// the primary is gone.
	TransactionsBehind int64
	// TimeBehind is the same gap expressed in seconds of writes, from the
	// heartbeat. It is nil when the heartbeat gave no reading, and zero whenever
	// TransactionsBehind is zero, since a replica that missed no transactions
	// loses no writes.
	TimeBehind *time.Duration
	// Reason explains why Name is empty.
	Reason string
}

// Election is the input to SelectFailoverCandidate.
type Election struct {
	Observed      topology.FailoverState
	KnownDiverged []string
	GTID          engine.GTIDModel
	// MaxTransactionsBehind bounds how far behind an elected replica may be. Nil
	// means unbounded, the behaviour of a cluster with no failoverPolicy.
	MaxTransactionsBehind *int64
	// ArchiveCovered (MySQL) is everything the binary-log archive holds. Among
	// candidates the preference ranks alike, one whose gtid_purged the archive
	// covers is tried first: a replica cloned after the archive's last file
	// holds its clone point in no binary log, and promoting it leaves a gap in
	// the archive if the old primary's unarchived tail is lost.
	ArchiveCovered string
	// Preferred orders the candidates, most preferred first. It only breaks ties
	// between replicas that are already safe to promote: a preferred replica that
	// does not hold every other candidate's transactions still loses to one that
	// does. Empty means ordinal order, the behaviour of a cluster that names no
	// preference.
	Preferred []string
	// ReferenceGTID is the position the lag bound is measured against: the last
	// position known for the primary being replaced. During failover the primary
	// is unreachable, so this comes from the persisted status snapshot, which can
	// lag the primary's true final position. The gap it yields is therefore a
	// lower bound on the transactions a promotion would lose. It is empty when no
	// snapshot exists, which degrades the measurement to peer-relative.
	ReferenceGTID string
	// MaxReplicationLag bounds how many seconds of writes an elected replica may
	// lose. Nil means unbounded, the behaviour of a cluster that sets no such
	// bound. It needs the heartbeat to be enabled; without a reading, a candidate
	// that is missing transactions cannot be shown to be within the bound and so
	// is not promoted.
	MaxReplicationLag *time.Duration
	// PrimaryDownFor is how long the primary has been failing, from
	// status.primaryFailingSince. It is what the election subtracts from each
	// replica's heartbeat age to recover the replication delay as it stood when
	// the primary died: with nothing stamping the table any more, every second the
	// primary stays down adds a second to every replica's reading.
	PrimaryDownFor time.Duration
	// Disowned (MySQL, see disownedSet) is what the binlog archive recorded as
	// disowned. A candidate holding any of it, executed or still in its relay
	// log, holds a dead branch and is refused, counted with the diverged. The
	// guard stands on its own: the divergence observation that should have
	// flagged the candidate can be blind for a pass.
	Disowned replication.GTIDSet
}

// SelectFailoverCandidate chooses the safest reachable async replica. The SQL
// applier must be running and its GTID set must contain every other candidate's.
// Equal GTID sets resolve to the first instance, preserving ordinal order.
//
// When MaxTransactionsBehind is set, replicas missing more than that many
// transactions are excluded first. If that excludes every replica the election
// is refused: promoting one would silently discard the transactions it never
// received, and the caller blocks the failover instead. Leaving the bound unset
// keeps the historical behaviour of promoting the best replica however far
// behind it is.
//
// Preferred only decides which of the surviving candidates is considered first.
// Every safety rule is applied to it exactly as it is to any other replica, so a
// preferred replica that cannot be proven safe is passed over rather than
// promoted.
func SelectFailoverCandidate(e Election) FailoverCandidate {
	observed, knownDiverged, gtidModel := e.Observed, e.KnownDiverged, e.GTID
	var candidates []string
	divergedSkipped := 0
	for _, name := range observed.InstanceNames {
		if name == observed.PrimaryName || slices.Contains(observed.Fenced, name) {
			continue
		}
		if slices.Contains(knownDiverged, name) {
			divergedSkipped++
			continue
		}
		status, ok := observed.Instances[name]
		if !ok || !status.Replica || !status.SQLRunning || status.GTID == "" {
			continue
		}
		// The relay log counts: the applier drains it before promotion (see
		// transactionsBehind), so a disowned transaction pulled but not yet
		// applied would still run on the new primary.
		if e.Disowned != nil && holdsDisowned(e.Disowned, status.GTID, status.RetrievedGTID) {
			divergedSkipped++
			continue
		}
		candidates = append(candidates, name)
	}
	if len(candidates) == 0 {
		if divergedSkipped > 0 {
			return FailoverCandidate{Reason: "every replica candidate has diverged from the failed primary (errant transactions); manual recovery required"}
		}
		return FailoverCandidate{Reason: "no healthy replica candidate available"}
	}

	behind, err := transactionsBehind(observed, candidates, gtidModel, e.ReferenceGTID)
	if err != nil {
		return FailoverCandidate{Reason: err.Error()}
	}
	eligible := withinBound(candidates, behind, e.MaxTransactionsBehind)
	if len(eligible) == 0 {
		closest := slices.MinFunc(candidates, func(a, b string) int {
			return int(behind[a] - behind[b])
		})
		return FailoverCandidate{
			TransactionsBehind: behind[closest],
			Reason: fmt.Sprintf(
				"the closest replica (%s) is %d transactions behind the failed primary, more than maxTransactionsBehind (%d); promoting it would lose those transactions",
				closest, behind[closest], *e.MaxTransactionsBehind),
		}
	}

	timeBehind := writesBehind(observed, eligible, behind, e.PrimaryDownFor)
	withinLag := withinLagBound(eligible, timeBehind, e.MaxReplicationLag)
	if len(withinLag) == 0 {
		return FailoverCandidate{Reason: lagBlockReason(eligible, timeBehind, *e.MaxReplicationLag)}
	}
	eligible = orderByPreference(withinLag, e.Preferred)
	eligible = orderByArchiveContinuity(eligible, e.Preferred, observed, e.ArchiveCovered)

	for _, candidate := range eligible {
		dominatesAll := true
		for _, other := range eligible {
			if candidate == other {
				continue
			}
			contains, err := gtidModel.Contains(
				observed.Instances[candidate].GTID,
				observed.Instances[other].GTID,
			)
			if err != nil {
				return FailoverCandidate{Reason: fmt.Sprintf("comparing gtid sets: %v", err)}
			}
			if !contains {
				dominatesAll = false
				break
			}
		}
		if dominatesAll {
			return FailoverCandidate{
				Name:               candidate,
				TransactionsBehind: behind[candidate],
				TimeBehind:         timeBehind[candidate],
			}
		}
	}
	return FailoverCandidate{Reason: "candidate replicas have diverged GTID sets that cannot be proven safe"}
}

// transactionsBehind measures, for each candidate, how many transactions it is
// missing relative to the most complete position anyone is known to have held.
//
// A replica's holdings are its executed set unioned with its retrieved set: relay
// log it has not applied yet is still data it holds, and the applier drains before
// promotion, so only transactions it never received are truly lost.
//
// The reference is referenceGTID, the departing primary's last known position,
// unioned with what the surviving replicas hold. Measuring against the survivors
// alone would be circular, since the candidate that wins the dominance check is
// by construction the most advanced survivor and would always score zero.
func transactionsBehind(
	observed topology.FailoverState,
	candidates []string,
	gtidModel engine.GTIDModel,
	referenceGTID string,
) (map[string]int64, error) {
	held := make(map[string]string, len(candidates))
	positions := make([]string, 0, len(candidates)+1)
	positions = append(positions, referenceGTID)
	for _, name := range candidates {
		status := observed.Instances[name]
		union, err := gtidModel.Union(status.GTID, status.RetrievedGTID)
		if err != nil {
			return nil, fmt.Errorf("merging gtid sets of %s: %w", name, err)
		}
		held[name] = union
		positions = append(positions, union)
	}
	reference, err := gtidModel.Union(positions...)
	if err != nil {
		return nil, fmt.Errorf("merging candidate gtid sets: %w", err)
	}
	behind := make(map[string]int64, len(candidates))
	for _, name := range candidates {
		missing, err := gtidModel.MissingCount(held[name], reference)
		if err != nil {
			return nil, fmt.Errorf("measuring lag of %s: %w", name, err)
		}
		behind[name] = missing
	}
	return behind, nil
}

// orderByPreference sorts candidates so the most preferred come first, keeping
// the relative order (which is ordinal order) of everything the preference does
// not mention. It reorders the pool the dominance check walks; it does not admit
// anyone to it, so a preferred replica still has to win the check on its own
// merits to be promoted.
func orderByPreference(candidates, preferred []string) []string {
	if len(preferred) == 0 {
		return candidates
	}
	rank := func(name string) int {
		if i := slices.Index(preferred, name); i >= 0 {
			return i
		}
		return len(preferred)
	}
	ordered := slices.Clone(candidates)
	slices.SortStableFunc(ordered, func(a, b string) int {
		return cmp.Compare(rank(a), rank(b))
	})
	return ordered
}

// orderByArchiveContinuity moves, within each preference rank, the candidates
// whose binary-log history the archive covers ahead of those it does not (see
// Election.ArchiveCovered), keeping the order otherwise. It never admits or
// drops a candidate: availability is not traded for archive continuity, and a
// gap a promotion leaves is reported and repaired by a base backup.
func orderByArchiveContinuity(
	candidates, preferred []string, observed topology.FailoverState, covered string,
) []string {
	if covered == "" {
		return candidates
	}
	rank := func(name string) int {
		if i := slices.Index(preferred, name); i >= 0 {
			return i
		}
		return len(preferred)
	}
	continuous := func(name string) int {
		if archiveCoversHistory(covered, observed.Instances[name].GTIDPurged) {
			return 0
		}
		return 1
	}
	ordered := slices.Clone(candidates)
	slices.SortStableFunc(ordered, func(a, b string) int {
		return cmp.Or(cmp.Compare(rank(a), rank(b)), cmp.Compare(continuous(a), continuous(b)))
	})
	return ordered
}

// archiveCoversHistory reports whether the archive holds every transaction of
// purged that falls in the stretch it archived: for each UUID the archive
// holds, purged must not reach past its first archived transaction into
// something the archive lacks. History older than the archive does not count.
func archiveCoversHistory(covered, purged string) bool {
	archive, err := replication.ParseGTIDSet(covered)
	if err != nil {
		return true
	}
	held, err := replication.ParseGTIDSet(purged)
	if err != nil {
		return true
	}
	for uuid, intervals := range held.Difference(archive) {
		first := archive[uuid]
		if len(first) == 0 {
			continue
		}
		for _, iv := range intervals {
			if iv.End >= first[0].Start {
				return false
			}
		}
	}
	return true
}

// withinBound drops candidates lagging by more than maxBehind, returning nothing
// when none qualify. A nil bound admits everyone.
func withinBound(candidates []string, behind map[string]int64, maxBehind *int64) []string {
	if maxBehind == nil {
		return candidates
	}
	var eligible []string
	for _, name := range candidates {
		if behind[name] <= *maxBehind {
			eligible = append(eligible, name)
		}
	}
	return eligible
}

// writesBehind estimates how many seconds of writes each candidate would lose by
// being promoted, from the heartbeat the primary was stamping. A nil entry means
// the candidate reported no heartbeat reading, so the question cannot be
// answered for it.
//
// Two corrections turn a raw heartbeat age into a loss estimate.
//
// The first is time. Once the primary stops stamping, nothing refreshes the
// table, so every replica's age climbs in step with the clock and by now carries
// however long the primary has been down on top of the delay it actually had.
// Subtracting primaryDownFor takes that back out. primaryDownFor is measured from
// when the operator noticed the primary failing, which is never earlier than the
// failure itself, so the subtraction is never too generous: what is left over
// states the loss as at least what it was, never less.
//
// The second is that lag and loss are not the same thing. A replica that holds
// every transaction the primary committed loses nothing by being promoted, no
// matter how far its applier trails: it drains its relay log before taking over,
// which costs time, not data. So a candidate the GTID comparison found missing
// nothing is reported as zero seconds behind, whatever its heartbeat says.
func writesBehind(
	observed topology.FailoverState,
	candidates []string,
	behind map[string]int64,
	primaryDownFor time.Duration,
) map[string]*time.Duration {
	out := make(map[string]*time.Duration, len(candidates))
	for _, name := range candidates {
		if behind[name] == 0 {
			out[name] = new(time.Duration)
			continue
		}
		age := observed.Instances[name].HeartbeatAge
		if age == nil {
			out[name] = nil
			continue
		}
		lost := max(*age-primaryDownFor, 0)
		out[name] = &lost
	}
	return out
}

// withinLagBound drops candidates that would lose more than maxLag seconds of
// writes, returning nothing when none qualify. A nil bound admits everyone.
//
// A candidate with no heartbeat reading is dropped rather than admitted. The
// bound is a promise about how much data a promotion may destroy, and a replica
// that cannot say how far behind it was is a replica that cannot keep it.
func withinLagBound(candidates []string, timeBehind map[string]*time.Duration, maxLag *time.Duration) []string {
	if maxLag == nil {
		return candidates
	}
	var eligible []string
	for _, name := range candidates {
		if lost := timeBehind[name]; lost != nil && *lost <= *maxLag {
			eligible = append(eligible, name)
		}
	}
	return eligible
}

// lagBlockReason explains which replica came closest to the time bound and by
// how much, or reports that none of them could be measured at all.
func lagBlockReason(candidates []string, timeBehind map[string]*time.Duration, maxLag time.Duration) string {
	var closest string
	for _, name := range candidates {
		lost := timeBehind[name]
		if lost == nil {
			continue
		}
		if closest == "" || *lost < *timeBehind[closest] {
			closest = name
		}
	}
	if closest == "" {
		return fmt.Sprintf(
			"maxReplicationLag (%s) is set but no replica reported a replication-lag heartbeat, "+
				"so none can be shown to be within it; check that spec.replication.heartbeat is enabled",
			maxLag)
	}
	return fmt.Sprintf(
		"the closest replica (%s) is %s of writes behind the failed primary, more than maxReplicationLag (%s); "+
			"promoting it would lose those writes",
		closest, timeBehind[closest].Round(time.Second), maxLag)
}

// archiveCovered is the archive's MySQL covered set as last reported.
func archiveCovered(cluster *mysqlv1alpha1.Cluster) string {
	if ca := cluster.Status.ContinuousArchiving; ca != nil && cluster.IsArchivingEnabled() {
		return ca.CoveredGTIDSet
	}
	return ""
}
