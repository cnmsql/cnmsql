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
	"reflect"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/internal/controller/topology"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/groupreplication"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/webserver"
)

type observedCluster struct {
	Phase       string
	PhaseReason string
	Ready       bool
	Progressing bool
	Plan        clusterPlan
	// PrimaryName is the instance acting as primary (fixed to ordinal 1 in M4).
	PrimaryName string
	// ReadyInstances is the number of instances reporting ready.
	ReadyInstances int
	// InstanceNames are the desired instance names, in ordinal order.
	InstanceNames []string
	// PrimaryGTIDReadAt is when the primary's gtid_executed in GTIDByInstance
	// was read; zero when it was not.
	PrimaryGTIDReadAt time.Time
	// GTIDByInstance maps instance name to its gtid_executed set.
	GTIDByInstance map[string]string
	// ReplicationLagByInstance maps instance name to its heartbeat reading, in
	// milliseconds. Instances that reported none are absent.
	ReplicationLagByInstance map[string]int64
	// ExecutableHashByInstance maps instance name to its reported instance-manager hash.
	ExecutableHashByInstance map[string]string
	// StatusByInstance maps instance name to the last successful control status.
	StatusByInstance map[string]*webserver.Status
	// DivergedInstances are reachable replicas whose executed GTID set is not
	// contained in the primary's (errant transactions). They cannot safely rejoin
	// without losing data, so they are surfaced rather than silently re-cloned.
	DivergedInstances []string
	// FencedInstances are instances whose Pod carries the fencing annotation.
	// They are excluded from routing and from failover candidacy and are kept
	// read-only by their in-Pod reconciler.
	FencedInstances []string
	// TerminatingInstances are instances whose Pod carries a DeletionTimestamp
	// (graceful termination, e.g. a node drain/eviction or manual delete) but is
	// still reachable. A terminating primary is the trigger for switchover-on-drain.
	TerminatingInstances []string
	// FailedInstances are instances whose Pod shows positive evidence of being
	// unable to run (Failed phase or a container stuck in CrashLoopBackOff after
	// repeated restarts). They mark a degradation independent of whether the
	// cluster ever finished provisioning.
	FailedInstances []string
	// ResizingPVCs are the instance PVC names whose storage expansion has not yet
	// completed (a Resizing or FileSystemResizePending condition is set). Surfaced
	// for observability; for an offline-expand backend a name persists until the
	// operator recycles the Pod and the resize finishes on remount.
	ResizingPVCs []string
	// ReplicationBrokenInstances are reachable replicas whose replication has
	// aborted with a recorded error (a stopped IO or SQL thread, e.g. a
	// duplicate-key conflict). Unlike a diverged replica — which is caught by GTID
	// comparison and reported separately — these are surfaced from the SQL-layer
	// error the in-Pod reconciler reports, so a replica that is Running but cannot
	// replicate is not mistaken for one still finishing provisioning.
	ReplicationBrokenInstances []string
	// CredentialMismatchInstances are instances whose control endpoint answered
	// but mysqld rejected the control connection's credentials (MySQL error
	// 1045, reported by the instance manager as a NotReadyReason). The endpoint
	// is reachable; the credential Secret and the MySQL account disagree. They
	// are surfaced as a credential problem rather than generic unreachability,
	// which a whole-cluster mismatch (a Secret changed without ALTER USER)
	// would otherwise look like.
	CredentialMismatchInstances []string
	// LagGatedInstances are replicas whose only readiness failure is the
	// replica readiness lag gate (spec.replication.maxReadyLag): replication is
	// healthy, they are just too far behind to serve reads yet.
	LagGatedInstances []string
	// MissingCredentialSecrets are account Secrets deleted from a cluster with
	// bootstrapped instances. The operator does not regenerate them (a fresh
	// password would match no account), so the cluster reports Degraded until
	// they are restored.
	MissingCredentialSecrets []string
	// ContinuousArchiving holds the primary's archiving frontier/health when
	// continuous archiving is enabled; nil otherwise.
	ContinuousArchiving *mysqlv1alpha1.ContinuousArchivingStatus
	// StorageObserved is true when at least one reachable instance reported its
	// data-volume usage. The StoragePressure condition is only set once there is a
	// signal to base it on, so a cluster whose instances are all unreachable (or
	// running an instance manager that predates storage reporting) does not get a
	// spurious StoragePressure=False.
	StorageObserved bool
	// StoragePressure is true when any instance's data-volume usage is at or above
	// storagePressurePercent. StoragePressureReason names the offending instances.
	StoragePressure       bool
	StoragePressureReason string
	// ReadOnlyProtectionObserved is true when at least one reachable instance
	// reported its storage-protection state (design/042), so the StorageReadOnly
	// condition is only set once there is a signal to base it on.
	ReadOnlyProtectionObserved bool
	// ReadOnlyProtectionEngaged lists the instances whose storage-protection
	// watchdog is currently holding the server read-only because the data
	// volume reached the threshold. Empty when protection is disabled or not
	// engaged anywhere.
	ReadOnlyProtectionEngaged []string
	// SemiSync is the primary's live semi-sync state (design 044).
	SemiSync semiSyncObservation
	// GroupReplication is the operator's aggregated view of the group under GR
	// mode (primary, members, quorum); nil for async clusters or before any
	// member is observed ONLINE. The sticky groupName/bootstrapped fields are
	// merged in patchStatus, not here.
	GroupReplication *mysqlv1alpha1.GroupReplicationStatus
	// OutOfRangePrimary is the acting primary when its ordinal is above the
	// desired count, empty otherwise. Scale-down cannot remove it, so the cluster
	// is not converged until a switchover brings the role back in range.
	OutOfRangePrimary string
	// BootstrapJobs are the cluster's running and failed instance bootstrap
	// Jobs (design 031).
	BootstrapJobs []bootstrapJobState
	// MariaDBTimeline is the primary timeline after this observation (MariaDB
	// only), recorded before divergence is judged against it.
	MariaDBTimeline timelineUpdate
}

// observe polls every desired instance and aggregates cluster-level readiness.
// The cluster is Ready when all desired instances report ready.
func (r *ClusterReconciler) observe(ctx context.Context, cluster *mysqlv1alpha1.Cluster, plan clusterPlan) (observedCluster, error) {
	controlClient := r.instanceControlClient()

	observed := observedCluster{
		Plan:                     plan,
		PrimaryName:              plan.primaryName(cluster),
		InstanceNames:            plan.instanceNames(cluster),
		GTIDByInstance:           map[string]string{},
		ReplicationLagByInstance: map[string]int64{},
		ExecutableHashByInstance: map[string]string{},
		StatusByInstance:         map[string]*webserver.Status{},
		Progressing:              true,
	}

	// A primary, or a promotion target, can sit above the desired count: a
	// failover can pick the highest ordinal just as a scale-down lowers
	// spec.instances. Scale-down never removes it, so observe it too, or the
	// switchover could never see its target and the rw Service would lose its
	// primary. It is left out of ReadyInstances, which Ready compares to the
	// desired count.
	outOfRange := outOfRangePrimaries(cluster, plan)
	observed.InstanceNames = append(observed.InstanceNames, outOfRange...)

	for _, i := range observedOrdinals(cluster, plan, outOfRange) {
		inst := plan.instanceFor(cluster, i)
		// Check the data PVC independently of the Pod: an offline-expand resize
		// lingers precisely while the volume is detached (no Pod), so gating this on
		// the Pod existing would hide the case the field exists to surface.
		pvc := &corev1.PersistentVolumeClaim{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: inst.PVCName}, pvc); err == nil {
			if pvcResizePending(pvc) {
				observed.ResizingPVCs = append(observed.ResizingPVCs, pvc.Name)
			}
		} else if !apierrors.IsNotFound(err) {
			return observedCluster{}, err
		}
		pod := &corev1.Pod{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: inst.Name}, pod); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return observedCluster{}, err
		}
		if isPodFenced(pod) {
			observed.FencedInstances = append(observed.FencedInstances, inst.Name)
		}
		if pod.DeletionTimestamp != nil {
			observed.TerminatingInstances = append(observed.TerminatingInstances, inst.Name)
		}
		if podFailed(pod) {
			observed.FailedInstances = append(observed.FailedInstances, inst.Name)
		}
		// Poll the control API for any Pod that is Ready or merely Running. The
		// control endpoint answers independently of the mysqld readiness probe, so a
		// replica whose replication thread has aborted (Running but not Ready) still
		// reports its status. That is exactly when we most need it: it lets us read
		// the diverged GTID and the SQL-layer error instead of going blind on the one
		// instance that is broken.
		if !podReady(pod) && !podRunning(pod) {
			continue
		}
		status, err := controlClient.Status(ctx, cluster, inst.Name)
		if err != nil || status == nil {
			continue
		}
		observed.StatusByInstance[inst.Name] = status
		if status.Role == webserver.RolePrimary {
			observed.PrimaryName = inst.Name
		}
		if status.GTIDExecuted != "" {
			observed.GTIDByInstance[inst.Name] = status.GTIDExecuted
		}
		if status.ExecutableHash != "" {
			observed.ExecutableHashByInstance[inst.Name] = status.ExecutableHash
		}
		if status.ReplicationLag != nil && status.ReplicationLag.LagMillis != nil {
			observed.ReplicationLagByInstance[inst.Name] = *status.ReplicationLag.LagMillis
		}
		if status.IsReady && i <= plan.Instances {
			observed.ReadyInstances++
		}
	}

	// Under heavy writes, replicas may apply transactions the primary committed
	// after we read its GTID. Re-read the primary's GTID last so its snapshot
	// reflects the most recent state and replicas are never seen as supersets.
	if observed.PrimaryName != "" {
		if status, err := controlClient.Status(ctx, cluster, observed.PrimaryName); err == nil && status.GTIDExecuted != "" {
			observed.GTIDByInstance[observed.PrimaryName] = status.GTIDExecuted
			observed.PrimaryGTIDReadAt = time.Now()
		}
	}

	// Record a change of primary before judging divergence, so a forked former
	// primary is judged against the epoch that disowned it.
	observed.MariaDBTimeline = nextMariaDBTimeline(cluster, observed, time.Now())
	topologyObservation := r.topologyReconciler(cluster).Observe(topologyObservationInput(observed, cluster, cluster.Status.GroupReplication, cluster.Status.DivergedInstances))
	if topologyObservation.PrimaryAuthoritative {
		observed.PrimaryName = topologyObservation.PrimaryName
	}
	// Read the archiver from the primary only once the topology has named it.
	// Under Group Replication every member reports role primary, so the name
	// picked up while polling can be any member, and only the elected one runs
	// the archiver.
	if cluster.IsArchivingEnabled() {
		observed.ContinuousArchiving = aggregateArchiving(observed, cluster.Status.ContinuousArchiving,
			cluster.Status.CurrentPrimaryGeneration)
		observed.ContinuousArchiving.Destination = archiveDestination(cluster)
	}
	observed.GroupReplication = topologyObservation.GroupReplication
	observed.DivergedInstances = topologyObservation.DivergedInstances
	observed.ReplicationBrokenInstances = topologyObservation.ReplicationBrokenInstances
	for _, name := range observed.DivergedInstances {
		// A diverged replica may keep its threads running while silently
		// diverging, so do not count it as a healthy ready instance.
		if status, ok := observed.StatusByInstance[name]; ok && status.IsReady {
			observed.ReadyInstances--
		}
	}

	observed.collectCredentialMismatches()

	observed.settleReadiness(cluster, plan)

	observed.StorageObserved, observed.StoragePressure, observed.StoragePressureReason = evaluateStoragePressure(observed)

	observed.ReadOnlyProtectionObserved, observed.ReadOnlyProtectionEngaged = evaluateReadOnlyProtection(observed)

	observed.SemiSync = evaluateSemiSync(cluster, observed)

	if err := r.observeProvisioning(ctx, cluster, plan, &observed); err != nil {
		return observedCluster{}, err
	}

	observed.computeClusterPhase(cluster, plan)
	return observed, nil
}

// observeProvisioning records what can hold up provisioning instances: the
// cluster's bootstrap Jobs and any deleted account Secret the operator must
// not regenerate.
func (r *ClusterReconciler) observeProvisioning(
	ctx context.Context, cluster *mysqlv1alpha1.Cluster, plan clusterPlan, observed *observedCluster,
) error {
	bootstrapJobs, err := r.observeBootstrapJobs(ctx, cluster)
	if err != nil {
		return err
	}
	observed.BootstrapJobs = bootstrapJobs
	missingSecrets, err := r.missingCredentialSecrets(ctx, cluster, plan)
	if err != nil {
		return err
	}
	observed.MissingCredentialSecrets = missingSecrets
	return nil
}

// collectCredentialMismatches lists the instances whose manager reported that
// mysqld rejected the control connection credentials (NotReadyReason), in
// ordinal order. Only instances that reported a status are considered; an
// instance the operator cannot reach at all stays a reachability problem.
func (o *observedCluster) collectCredentialMismatches() {
	for _, name := range o.InstanceNames {
		status, ok := o.StatusByInstance[name]
		if !ok {
			continue
		}
		switch status.NotReadyReason {
		case webserver.ReasonCredentialMismatch:
			o.CredentialMismatchInstances = append(o.CredentialMismatchInstances, name)
		case webserver.ReasonReplicationLag:
			o.LagGatedInstances = append(o.LagGatedInstances, name)
		}
	}
}

// settleReadiness decides Ready: every desired instance reports ready, none has
// diverged, and the primary is within the desired count. A primary above it
// means the cluster still holds an instance it was asked to drop.
func (o *observedCluster) settleReadiness(cluster *mysqlv1alpha1.Cluster, plan clusterPlan) {
	if o.PrimaryName != "" && !instanceInRange(cluster, plan, o.PrimaryName) {
		o.OutOfRangePrimary = o.PrimaryName
	}
	o.Ready = o.ReadyInstances == plan.Instances && len(o.DivergedInstances) == 0 && o.OutOfRangePrimary == ""
	o.Progressing = !o.Ready
}

// outOfRangePrimaries returns the current primary and the promotion target when
// their ordinal is above the desired instance count, deduplicated and in that
// order.
func outOfRangePrimaries(cluster *mysqlv1alpha1.Cluster, plan clusterPlan) []string {
	var names []string
	for _, name := range []string{cluster.Status.CurrentPrimary, cluster.Status.TargetPrimary} {
		if _, ok := instanceOrdinal(cluster, name); !ok || instanceInRange(cluster, plan, name) ||
			slices.Contains(names, name) {
			continue
		}
		names = append(names, name)
	}
	return names
}

// observedOrdinals lists the ordinals observe polls: every desired instance,
// then the out-of-range primaries.
func observedOrdinals(cluster *mysqlv1alpha1.Cluster, plan clusterPlan, outOfRange []string) []int {
	ordinals := make([]int, 0, plan.Instances+len(outOfRange))
	for i := 1; i <= plan.Instances; i++ {
		ordinals = append(ordinals, i)
	}
	for _, name := range outOfRange {
		ordinal, _ := instanceOrdinal(cluster, name)
		ordinals = append(ordinals, ordinal)
	}
	return ordinals
}

// evaluateStoragePressure aggregates the per-instance data-volume usage into the
// cluster-level StoragePressure signal. It reports whether any instance reported
// usage at all (observed), whether any is at or above the threshold (pressure),
// and a message naming the instances over the threshold.
//
// The message deliberately lists only instance names, not live percentages: the
// usage gauge changes on every write, and folding it into the condition message
// would patch the Cluster status on every reconcile. The precise figure lives in
// the Prometheus volume metrics and the point-in-time pressure Event instead.
func evaluateStoragePressure(observed observedCluster) (bool, bool, string) {
	var anyObserved bool
	var pressured []string
	for _, name := range observed.InstanceNames {
		status := observed.StatusByInstance[name]
		if status == nil || status.Storage == nil || status.Storage.CapacityBytes <= 0 {
			continue
		}
		anyObserved = true
		usedPercent := float64(status.Storage.UsedBytes) / float64(status.Storage.CapacityBytes) * 100
		if usedPercent >= storagePressurePercent {
			pressured = append(pressured, name)
		}
	}
	if !anyObserved {
		return false, false, ""
	}
	if len(pressured) == 0 {
		return true, false, fmt.Sprintf("All instance data volumes are below %d%% usage", storagePressurePercent)
	}
	return true, true, fmt.Sprintf("Data volume usage is at or above %d%% on instance(s): %s",
		storagePressurePercent, strings.Join(pressured, ", "))
}

// evaluateReadOnlyProtection collects the instances whose storage-protection
// watchdog is holding the server read-only (design/042). It reports whether any
// instance status was observed at all, and the engaged instance names.
func evaluateReadOnlyProtection(observed observedCluster) (bool, []string) {
	var engaged []string
	var anyObserved bool
	for _, name := range observed.InstanceNames {
		status := observed.StatusByInstance[name]
		if status == nil {
			continue
		}
		anyObserved = true
		if status.ReadOnlyProtectionEngaged {
			engaged = append(engaged, name)
		}
	}
	return anyObserved, engaged
}

// semiSyncObservation is the primary's live semi-sync state (design 044).
type semiSyncObservation struct {
	// Observed is true when the primary reported its live semi-sync flag this
	// pass. The SemiSyncDegraded condition is left as it was otherwise, so an
	// unreachable primary or an older instance manager never flips it.
	Observed bool
	// Primary is the instance the observation came from.
	Primary string
	// Degraded is true when the primary's flag has been OFF for at least
	// spec.mysql.semiSync.degradedAfterSeconds, or its read-only fence holds.
	Degraded bool
	// ReadOnly is true while the primary's semi-sync read-only fence holds.
	ReadOnly bool
}

// evaluateSemiSync reads the primary's live semi-sync state for the
// SemiSyncDegraded condition.
func evaluateSemiSync(cluster *mysqlv1alpha1.Cluster, observed observedCluster) semiSyncObservation {
	if !cluster.IsSemiSyncEnabled() || cluster.IsGroupReplication() || observed.PrimaryName == "" {
		return semiSyncObservation{}
	}
	status := observed.StatusByInstance[observed.PrimaryName]
	if status == nil || status.SemiSync.SourceActive == nil {
		return semiSyncObservation{}
	}
	obs := semiSyncObservation{
		Observed: true,
		Primary:  observed.PrimaryName,
		ReadOnly: status.SemiSyncReadOnlyEngaged,
	}
	if !*status.SemiSync.SourceActive && status.SemiSync.InactiveSeconds != nil {
		inactive := time.Duration(*status.SemiSync.InactiveSeconds) * time.Second
		obs.Degraded = inactive >= cluster.SemiSyncDegradedAfter()
	}
	obs.Degraded = obs.Degraded || obs.ReadOnly
	return obs
}

// Reasons of the SemiSyncDegraded condition.
const (
	semiSyncReasonActive       = "SemiSyncActive"
	semiSyncReasonAsynchronous = "PrimaryAsynchronous"
	semiSyncReasonReadOnly     = "PrimaryReadOnly"
)

// applySemiSyncDegradedCondition mirrors the primary's live semi-sync state
// into the SemiSyncDegraded condition. The condition exists only while
// semi-sync is enabled, and is only set from a pass where the primary reported
// the live flag. The message names the primary but no durations, so the
// condition does not churn while the window lasts.
func (r *ClusterReconciler) applySemiSyncDegradedCondition(latest *mysqlv1alpha1.Cluster, observed observedCluster) {
	if !latest.IsSemiSyncEnabled() || latest.IsGroupReplication() {
		apimeta.RemoveStatusCondition(&latest.Status.Conditions, mysqlv1alpha1.ConditionSemiSyncDegraded)
		return
	}
	obs := observed.SemiSync
	if !obs.Observed {
		return
	}
	reason := semiSyncReasonActive
	message := fmt.Sprintf("Primary %s replicates semi-synchronously", obs.Primary)
	switch {
	case obs.ReadOnly:
		reason = semiSyncReasonReadOnly
		message = fmt.Sprintf("Primary %s fell back to asynchronous replication; "+
			"the semi-sync read-only fence pauses writes until enough replicas acknowledge again", obs.Primary)
	case obs.Degraded:
		reason = semiSyncReasonAsynchronous
		message = fmt.Sprintf("Primary %s fell back to asynchronous replication; "+
			"its commits are not acknowledged by any replica and a failover can lose them", obs.Primary)
	}
	apimeta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
		Type:               mysqlv1alpha1.ConditionSemiSyncDegraded,
		Status:             conditionStatus(obs.Degraded),
		Reason:             reason,
		Message:            message,
		ObservedGeneration: latest.Generation,
	})
}

// recordSemiSyncEvents emits the SemiSyncDegraded transitions as events: a
// Warning when the primary is reported asynchronous or fenced read-only, a
// Normal one when it recovers.
func (r *ClusterReconciler) recordSemiSyncEvents(ctx context.Context, latest *mysqlv1alpha1.Cluster, before *metav1.Condition) {
	after := apimeta.FindStatusCondition(latest.Status.Conditions, mysqlv1alpha1.ConditionSemiSyncDegraded)
	if after == nil {
		return
	}
	wasDegraded := before != nil && before.Status == metav1.ConditionTrue
	wasReadOnly := before != nil && before.Reason == semiSyncReasonReadOnly
	isDegraded := after.Status == metav1.ConditionTrue
	isReadOnly := after.Reason == semiSyncReasonReadOnly
	log := logf.FromContext(ctx)
	emit := func(eventType, reason, message string) {
		if r.Recorder != nil {
			r.Recorder.Event(latest, eventType, reason, message)
		}
	}
	switch {
	case isDegraded && !wasDegraded:
		log.Info("Semi-sync degraded", "reason", after.Reason, "message", after.Message)
		emit(corev1.EventTypeWarning, eventSemiSyncDegraded, after.Message)
	case !isDegraded && wasDegraded:
		log.Info("Semi-sync restored", "message", after.Message)
		emit(corev1.EventTypeNormal, eventSemiSyncRestored, after.Message)
	}
	switch {
	case isReadOnly && !wasReadOnly:
		emit(corev1.EventTypeWarning, eventSemiSyncReadOnly, after.Message)
	case !isReadOnly && wasReadOnly:
		emit(corev1.EventTypeNormal, eventSemiSyncReadOnlyReleased, "Semi-sync read-only fence released; writes resumed")
	}
}

// computeClusterPhase sets the Phase, PhaseReason, Ready, and Progressing
// fields based on the aggregated observation.
func (o *observedCluster) computeClusterPhase(cluster *mysqlv1alpha1.Cluster, plan clusterPlan) {
	if isFullOutage(cluster, *o) {
		o.Phase = topology.PhaseFullOutage
		o.PhaseReason = "all members are down; re-bootstrapping the group from the most advanced member"
		o.Ready = false
		o.Progressing = false
	} else if isQuorumLost(cluster, *o) {
		o.Phase = topology.PhaseBlocked
		o.PhaseReason = "group has lost quorum; manual recovery required"
		o.Ready = false
		o.Progressing = false
	} else {
		switch {
		case len(o.DivergedInstances) > 0:
			o.Phase = topology.PhaseDegraded
			o.PhaseReason = fmt.Sprintf("replica(s) diverged from primary %s and cannot safely rejoin: %s",
				o.PrimaryName, strings.Join(o.DivergedInstances, ", "))
		case len(failedBootstrapJobs(o.BootstrapJobs)) > 0:
			// Before the cluster is established a failed bootstrap needs a spec
			// change or a retry by hand; after it, only a replica's join failed.
			o.Phase = topology.PhaseBlocked
			if cluster.IsEstablished() {
				o.Phase = topology.PhaseDegraded
			} else {
				o.Progressing = false
			}
			o.PhaseReason = bootstrapFailureReason(failedBootstrapJobs(o.BootstrapJobs))
		case len(o.MissingCredentialSecrets) > 0:
			// The instances keep serving on the password they last read, and the
			// reconcile (failover included) carries on; what the cluster cannot do
			// is bootstrap or restart an instance until the Secrets are back.
			o.Phase = topology.PhaseDegraded
			o.PhaseReason = fmt.Sprintf("credential Secret(s) missing: %s; %s",
				strings.Join(o.MissingCredentialSecrets, ", "), missingCredentialAdvice)
		case o.Ready:
			o.Phase = topology.PhaseReady
			o.PhaseReason = "All instances are ready"
		case len(o.FailedInstances) > 0 || len(o.ReplicationBrokenInstances) > 0:
			o.Phase = topology.PhaseDegraded
			o.PhaseReason = degradedReason(*o, plan)
		case o.OutOfRangePrimary != "" && o.ReadyInstances == plan.Instances:
			// Every desired instance is fine; the cluster only still holds a primary
			// it was asked to drop. The switchover path moves the role, then
			// scale-down removes it.
			o.Phase = topology.PhaseProvisioning
			o.PhaseReason = fmt.Sprintf("primary %s is above the desired %d instances; switching over before scaling down",
				o.OutOfRangePrimary, plan.Instances)
		case cluster.IsEstablished():
			o.Phase = topology.PhaseDegraded
			o.PhaseReason = degradedReason(*o, plan)
		case o.ReadyInstances == 0 && len(o.BootstrapJobs) > 0:
			j := o.BootstrapJobs[0]
			o.Phase = topology.PhasePending
			o.PhaseReason = fmt.Sprintf("Waiting for bootstrap Job %s (%s) of %s", j.Job, j.Mode, j.Instance)
			// An unschedulable Job Pod never makes progress on its own, so the
			// indefinite wait carries the scheduler's refusal: otherwise the only
			// FailedScheduling evidence sits on the Job's Pod, invisible from here.
			if j.Unschedulable {
				o.PhaseReason += fmt.Sprintf("; its Pod cannot schedule: %s", j.UnschedulableMessage)
			}
		case o.ReadyInstances == 0:
			o.Phase = topology.PhasePending
			o.PhaseReason = "Waiting for the primary instance"
		default:
			o.Phase = topology.PhaseProvisioning
			o.PhaseReason = fmt.Sprintf("%d/%d instances ready", o.ReadyInstances, plan.Instances)
		}
	}
}

// establishedPhase reports whether a persisted phase implies the cluster had
// already completed initial provisioning. It exists only to backfill
// EstablishedAt for clusters last reconciled before that field existed; new
// establishment is recorded directly when the cluster first becomes Ready.
//
// The backfill is an explicit allowlist: only Ready and Degraded qualify,
// because Degraded is reachable only after the cluster was once Ready, so a
// cluster last reconciled in either of them can only be one that predates the
// field. Every other phase must not count — since design 031 a failed FIRST
// bootstrap persists Blocked, and stamping it established would make
// IsEstablished refuse the bootstrap-Job retry after the user fixes the spec.
// A cluster in any other phase gets EstablishedAt stamped directly by a Ready
// observation on its next healthy reconcile, so the backfill stays self-healing.
func establishedPhase(phase string) bool {
	switch phase {
	case topology.PhaseReady, topology.PhaseDegraded:
		return true
	default:
		return false
	}
}

// crashLoopRestartThreshold is how many container restarts must accumulate
// before a CrashLoopBackOff Pod is treated as a failed instance rather than a
// transient restart during normal startup (e.g. a replica briefly restarting
// while it waits for the primary to accept connections).
const crashLoopRestartThreshold = 3

// podFailed reports positive evidence that an instance Pod cannot run: the Pod
// reached the Failed phase, or a container is stuck in CrashLoopBackOff after
// repeated restarts. This is deliberately narrower than "not ready" so that a
// node which simply has not finished coming up is not mistaken for one that
// cannot start at all.
func podFailed(pod *corev1.Pod) bool {
	if pod.Status.Phase == corev1.PodFailed {
		return true
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if w := cs.State.Waiting; w != nil && w.Reason == "CrashLoopBackOff" &&
			cs.RestartCount >= crashLoopRestartThreshold {
			return true
		}
	}
	return false
}

// degradedReason describes which desired instances are keeping the cluster from
// being fully ready, so the Degraded phase points at the problem. Failed
// instances (cannot start), instances with a broken replication thread, and
// instances whose control account mysqld rejects are called out separately from
// instances that are merely unreachable or still not ready.
func degradedReason(observed observedCluster, plan clusterPlan) string {
	base := fmt.Sprintf("%d/%d instances ready", observed.ReadyInstances, plan.Instances)
	// Instances explained by a more specific clause below are excluded from the
	// generic "unreachable or not ready" list so each is named once.
	explained := map[string]bool{}
	for _, name := range observed.FailedInstances {
		explained[name] = true
	}
	for _, name := range observed.ReplicationBrokenInstances {
		explained[name] = true
	}
	for _, name := range observed.CredentialMismatchInstances {
		explained[name] = true
	}
	for _, name := range observed.LagGatedInstances {
		explained[name] = true
	}
	var detail []string
	if len(observed.FailedInstances) > 0 {
		detail = append(detail, "failing to start: "+strings.Join(observed.FailedInstances, ", "))
	}
	if len(observed.ReplicationBrokenInstances) > 0 {
		var broken []string
		for _, name := range observed.ReplicationBrokenInstances {
			if status, ok := observed.StatusByInstance[name]; ok && status.Replication != nil && status.Replication.LastError != "" {
				broken = append(broken, fmt.Sprintf("%s (%s)", name, status.Replication.LastError))
				continue
			}
			broken = append(broken, name)
		}
		detail = append(detail, "replication broken: "+strings.Join(broken, ", "))
	}
	if len(observed.CredentialMismatchInstances) > 0 {
		detail = append(detail, "credential mismatch: "+strings.Join(observed.CredentialMismatchInstances, ", ")+
			" (mysqld rejected the control connection credentials; run ALTER USER to the Secret's value or restore the Secret)")
	}
	if len(observed.LagGatedInstances) > 0 {
		detail = append(detail, "behind maxReadyLag: "+strings.Join(observed.LagGatedInstances, ", "))
	}
	var notReady []string
	for _, name := range unreadyInstanceNames(observed) {
		if !explained[name] {
			notReady = append(notReady, name)
		}
	}
	if len(notReady) > 0 {
		detail = append(detail, "unreachable or not ready: "+strings.Join(notReady, ", "))
	}
	if len(detail) == 0 {
		return base
	}
	return base + "; " + strings.Join(detail, "; ")
}

// unreadyInstanceNames returns the desired instances that are not reporting
// ready, in ordinal order: either unreachable (no control status was obtained)
// or reachable but not ready.
func unreadyInstanceNames(observed observedCluster) []string {
	var out []string
	for _, name := range observed.InstanceNames {
		if status, ok := observed.StatusByInstance[name]; !ok || !status.IsReady {
			out = append(out, name)
		}
	}
	return out
}

// aggregateArchiving derives the cluster-level archiving status from the
// primary instance's reported archiver state. Archiving is authoritative only
// on the primary (the single writer), so that is the instance whose frontier
// the cluster surfaces.
//
// The fields read from the archive index (forks, disowned set, gaps, coverage,
// oldest segment) are the exception: they describe the archive, not the
// primary, and change only when a current primary's fork check says so (see
// archiveReportCurrent). Until then prior's fields carry over, so a failover
// does not briefly report an unforked archive, and a returning old primary
// re-reporting its pre-fence view cannot wipe what its successor recorded.
func aggregateArchiving(
	observed observedCluster, prior *mysqlv1alpha1.ContinuousArchivingStatus, generation int64,
) *mysqlv1alpha1.ContinuousArchivingStatus {
	out := &mysqlv1alpha1.ContinuousArchivingStatus{Enabled: true}
	status, ok := observed.StatusByInstance[observed.PrimaryName]
	if !ok || status.Archiving == nil {
		carryForks(out, prior)
		return out
	}
	a := status.Archiving
	out.LastArchivedBinlog = a.LastArchivedBinlog
	out.LastArchivedGTID = a.LastArchivedGTID
	out.LastArchivedTime = parseInstanceTime(a.LastArchivedTime)
	out.PendingFiles = a.PendingFiles
	out.LastFailureReason = a.LastError
	out.LastFailureTime = parseInstanceTime(a.LastErrorTime)
	out.PurgeHeldBy = a.PurgeHeldBy
	out.PurgeHeldSince = parseInstanceTime(a.PurgeHeldSince)
	if !archiveReportCurrent(a, generation) {
		carryForks(out, prior)
		return out
	}
	out.OldestSegmentPosition = a.OldestSegmentPosition
	out.DisownedGTIDs = a.DisownedGTIDs
	out.Gaps = a.Gaps
	out.CoveredGTIDSet = a.CoveredGTIDSet
	if len(out.Gaps) > 0 {
		now := metav1.Now()
		out.GapsSince = &now
		if prior != nil && prior.GapsSince != nil && slices.Equal(prior.Gaps, out.Gaps) {
			out.GapsSince = prior.GapsSince
		}
	}
	for _, fork := range a.Forks {
		out.ForkGTIDs = append(out.ForkGTIDs, fork.GTIDs)
		if at := parseInstanceTime(fork.DetectedAt); at != nil &&
			(out.ForkDetectedAt == nil || at.Before(out.ForkDetectedAt)) {
			out.ForkDetectedAt = at
		}
	}
	return out
}

// archiveReportCurrent reports whether an archiving report speaks for the
// archive index: its fork check ran, under the Cluster's current primary
// generation. A check under an older generation is a superseded primary's
// view, e.g. a returning old primary that kept its pre-fence state while
// unreachable and reports it as primary until it is demoted; its successor
// may have recorded forks since, which that view does not carry. Generations
// rise by one with every change of currentPrimary, so unlike the check's wall
// clock they order checks made on different hosts.
//
// A report without a generation (an instance manager older than the field)
// is not current once the Cluster has had a primary generation: the recorded
// fields wait for the primary to run one that reports it.
func archiveReportCurrent(a *webserver.ArchivingStatus, generation int64) bool {
	return a != nil && a.ForkCheckedAt != "" && a.ForkCheckGeneration >= generation
}

// primaryArchiveReport is the primary's archiving report when it is current
// (see archiveReportCurrent), nil otherwise: the readers of the archive
// index's fields then fall back to the last ones recorded in status.
func primaryArchiveReport(observed observedCluster, cluster *mysqlv1alpha1.Cluster) *webserver.ArchivingStatus {
	status, ok := observed.StatusByInstance[observed.PrimaryName]
	if !ok || !archiveReportCurrent(status.Archiving, cluster.Status.CurrentPrimaryGeneration) {
		return nil
	}
	return status.Archiving
}

// carryForks copies the fork fields of the last reported archiving status.
func carryForks(out, prior *mysqlv1alpha1.ContinuousArchivingStatus) {
	if prior == nil {
		return
	}
	out.ForkGTIDs = prior.ForkGTIDs
	out.ForkDetectedAt = prior.ForkDetectedAt
	out.OldestSegmentPosition = prior.OldestSegmentPosition
	out.DisownedGTIDs = prior.DisownedGTIDs
	out.Gaps = prior.Gaps
	out.GapsSince = prior.GapsSince
	out.CoveredGTIDSet = prior.CoveredGTIDSet
}

// applyArchivingStatus records the archiving status the observation produced.
// A status patch made without observing the instances (an early return of the
// reconcile) carries none; it keeps the last report, whose fork records and
// frontier still describe the archive, rather than wiping it until the next
// full pass. Turning archiving off clears it.
func applyArchivingStatus(latest *mysqlv1alpha1.Cluster, observed observedCluster) {
	switch {
	case !latest.IsArchivingEnabled():
		latest.Status.ContinuousArchiving = nil
	case observed.ContinuousArchiving != nil:
		latest.Status.ContinuousArchiving = observed.ContinuousArchiving
	}
}

// eventArchiveMoved is the Warning event reason for a change of the archive
// destination.
const eventArchiveMoved = "ArchiveMoved"

// archiveDestination is the location the cluster archives binary logs to.
func archiveDestination(cluster *mysqlv1alpha1.Cluster) string {
	return cluster.BinlogObjectStore().Location()
}

// recordArchiveMovedEvent warns when the archive destination changed since the
// last reported status. Backups anchored before the move need the old store
// for point-in-time recovery, so the user should know and take a new one.
func (r *ClusterReconciler) recordArchiveMovedEvent(latest, before *mysqlv1alpha1.Cluster) {
	if r.Recorder == nil || latest.Status.ContinuousArchiving == nil || before.Status.ContinuousArchiving == nil {
		return
	}
	from, to := before.Status.ContinuousArchiving.Destination, latest.Status.ContinuousArchiving.Destination
	if from == "" || to == "" || from == to {
		return
	}
	r.Recorder.Eventf(latest, corev1.EventTypeWarning, eventArchiveMoved,
		"Binary-log archive moved from %s to %s; the new archive starts at the oldest binary log on the primary, "+
			"so take a new base backup. Point-in-time recovery from older backups needs the old store", from, to)
}

// parseInstanceTime converts a timestamp the instance manager reports over its
// status API, which is RFC3339 text, into the Kubernetes time the status surfaces.
// An unparseable stamp is dropped rather than propagated: a status field that
// cannot be read as a time is worth less than an absent one.
func parseInstanceTime(stamp string) *metav1.Time {
	if stamp == "" {
		return nil
	}
	parsed, err := time.Parse(time.RFC3339, stamp)
	if err != nil {
		return nil
	}
	return new(metav1.NewTime(parsed))
}

// archivingHealthy reports whether continuous archiving is keeping up: no
// recorded failure on the primary. Archive lag (pending files) alone is
// reported but is not treated as unhealthy unless it stalls with an error.
func archivingHealthy(status *mysqlv1alpha1.ContinuousArchivingStatus) bool {
	return status != nil && status.LastFailureReason == ""
}

func podReady(pod *corev1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// podRunning reports whether the Pod has reached the Running phase, meaning its
// containers have started. The control API may answer for a Running Pod even
// when it is not Ready, which is the case we rely on to read status from an
// instance whose mysqld readiness probe is failing.
func podRunning(pod *corev1.Pod) bool {
	return pod.Status.Phase == corev1.PodRunning
}

func (r *ClusterReconciler) patchStatus(ctx context.Context, cluster *mysqlv1alpha1.Cluster, observed observedCluster) error {
	latest := &mysqlv1alpha1.Cluster{}
	key := types.NamespacedName{Namespace: cluster.Namespace, Name: cluster.Name}
	if err := r.Get(ctx, key, latest); err != nil {
		return err
	}
	before := latest.DeepCopy()
	// currentPrimary is owned by the instance that promotes itself (single
	// writer); the operator only reads it. Everything else is operator-observed.
	if len(observed.InstanceNames) > 0 {
		latest.Status.Instances = observed.Plan.Instances
		latest.Status.InstanceNames = observed.InstanceNames
		latest.Status.LatestGeneratedNode = observed.Plan.Instances
		latest.Status.Image = observed.Plan.Image
	} else {
		latest.Status.Instances = latest.Spec.Instances
		latest.Status.InstanceNames = nil
		latest.Status.LatestGeneratedNode = 0
		latest.Status.Image = ""
	}
	// Publish the label selector for the scale sub-resource so autoscalers
	// (HPA, VPA) can discover the instance Pods managed by this Cluster. It is
	// derived from the cluster name, so it is stable across reconciles and
	// independent of the observed pods.
	latest.Status.LabelSelector = latest.GetInstancesSelector()
	latest.Status.ObservedGeneration = latest.Generation
	latest.Status.Flavor = latest.ResolvedFlavor()
	latest.Status.Phase = observed.Phase
	latest.Status.PhaseReason = observed.PhaseReason
	latest.Status.ReadyInstances = observed.ReadyInstances
	latest.Status.DivergedInstances = observed.DivergedInstances
	latest.Status.FencedInstances = observed.FencedInstances
	latest.Status.FailedInstances = observed.FailedInstances
	latest.Status.ReplicationBrokenInstances = observed.ReplicationBrokenInstances
	latest.Status.ResizingPVC = observed.ResizingPVCs
	// EstablishedAt is sticky: record it the first time the cluster is fully ready
	// (or backfill it for a cluster whose persisted phase already implies it was
	// operational, for upgrades that predate this field) and never clear it. It is
	// what Cluster.IsEstablished reads, so a transient drop to a provisioning phase no
	// longer erases that the cluster was once established.
	if latest.Status.EstablishedAt == nil && (observed.Ready || establishedPhase(before.Status.Phase)) {
		latest.Status.EstablishedAt = &metav1.Time{Time: time.Now()}
	}
	r.topologyReconciler(latest).MergeStatus(latest, topology.Observation{
		GroupReplication: observed.GroupReplication,
	})
	latest.Status.Certificates = r.certificateStatus(ctx, latest, observed.Plan)
	applyArchivingStatus(latest, observed)
	if observed.MariaDBTimeline.Observed {
		latest.Status.MariaDBTimeline = observed.MariaDBTimeline.Timeline
	}
	latest.Status.OperatorExecutableHash = r.OperatorExecutableHash
	if len(observed.ExecutableHashByInstance) > 0 {
		latest.Status.ExecutableHashByInstance = observed.ExecutableHashByInstance
	}
	r.applyContinuousArchivingCondition(latest, observed)
	wasPurgeHeld := apimeta.IsStatusConditionTrue(before.Status.Conditions, mysqlv1alpha1.ConditionBinlogPurgeHeld)
	applyBinlogPurgeHeldCondition(latest, time.Now())
	wasForked := apimeta.IsStatusConditionTrue(before.Status.Conditions, mysqlv1alpha1.ConditionArchiveForked)
	applyArchiveForkedCondition(latest)
	wasGapped := apimeta.IsStatusConditionTrue(before.Status.Conditions, mysqlv1alpha1.ConditionArchiveGap)
	r.applyArchiveGapCondition(ctx, latest)
	apimeta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
		Type:               conditionReady,
		Status:             conditionStatus(observed.Ready),
		Reason:             observed.Phase,
		Message:            observed.PhaseReason,
		ObservedGeneration: latest.Generation,
	})
	apimeta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
		Type:               conditionProgressing,
		Status:             conditionStatus(observed.Progressing),
		Reason:             observed.Phase,
		Message:            observed.PhaseReason,
		ObservedGeneration: latest.Generation,
	})
	// Capture the prior pressure state before updating the condition so the event
	// below fires only on the transition, not on every reconcile while pressured.
	wasStoragePressured := apimeta.IsStatusConditionTrue(before.Status.Conditions, conditionStoragePressure)
	r.applyStoragePressureCondition(latest, observed)
	wasStorageProtected := apimeta.IsStatusConditionTrue(before.Status.Conditions, conditionStorageReadOnly)
	r.applyStorageReadOnlyCondition(latest, observed)
	semiSyncBefore := apimeta.FindStatusCondition(before.Status.Conditions, mysqlv1alpha1.ConditionSemiSyncDegraded)
	r.applySemiSyncDegradedCondition(latest, observed)
	wasBootstrapFailed := apimeta.IsStatusConditionTrue(before.Status.Conditions, mysqlv1alpha1.ConditionBootstrapFailed)
	if len(observed.InstanceNames) > 0 {
		r.applyBootstrapFailedCondition(latest, observed)
	}
	// gtid_executed advances on every write, so persisting it on every reconcile
	// would patch the Cluster status (an etcd write) continuously under load. So
	// we refresh it only when (a) some other part of the status is already
	// changing and the write is happening anyway, or (b) the last persisted
	// snapshot is older than gtidPersistInterval, so it stays reasonably fresh
	// without writing on every reconcile.
	//
	// Live decisions read the live gtid_executed. This snapshot matters for one
	// thing only, the failover promotion bound: once the primary is gone nobody
	// can read its position, and this is the only record of what it last held.
	// So the entries are merged rather than replaced. Dropping an instance's
	// position because it stopped answering would erase the very value failover
	// needs. Staleness is safe in one direction: an old snapshot understates how
	// far the primary got, which makes the measured gap a lower bound on what a
	// promotion would lose.
	otherChanged := !reflect.DeepEqual(before.Status, latest.Status)
	if len(observed.GTIDByInstance) > 0 && (otherChanged || gtidSnapshotStale(before.Status.GTIDExecutedUpdatedAt)) {
		merged := make(map[string]string, len(observed.InstanceNames))
		for _, name := range observed.InstanceNames {
			if gtid, ok := observed.GTIDByInstance[name]; ok {
				merged[name] = gtid
				continue
			}
			// Unreachable this pass: keep the last position we saw it at. Instances
			// absent from InstanceNames (scaled down) fall out of the map entirely.
			if gtid, ok := latest.Status.GTIDExecutedByInstance[name]; ok {
				merged[name] = gtid
			}
		}
		latest.Status.GTIDExecutedByInstance = merged
		latest.Status.GTIDExecutedUpdatedAt = &metav1.Time{Time: time.Now()}
	}
	// The heartbeat readings are throttled too, but on their own and far shorter
	// clock. They exist to be read by a human or a dashboard, and a lag number is
	// worth nothing if it is not recent: on the gtid snapshot's schedule a steady
	// healthy cluster would refresh it every five minutes, leaving whatever value
	// happened to be there while the replica was still catching up on startup
	// standing as the truth for the next five.
	//
	// Nothing in the operator reads them back, so unlike the GTID positions they
	// are replaced rather than merged. A reading from an instance that has since
	// gone quiet is not worth keeping: it would only invite someone to trust a
	// number that stopped being true.
	if otherChanged || lagSnapshotStale(before.Status.ReplicationLagUpdatedAt) {
		latest.Status.ReplicationLagByInstance = nil
		if len(observed.ReplicationLagByInstance) > 0 {
			latest.Status.ReplicationLagByInstance = observed.ReplicationLagByInstance
			latest.Status.ReplicationLagUpdatedAt = &metav1.Time{Time: time.Now()}
		}
	}
	r.judgeBackups(ctx, latest, observed)
	if reflect.DeepEqual(before.Status, latest.Status) {
		return nil
	}
	if before.Status.Phase != observed.Phase {
		logf.FromContext(ctx).Info("Cluster phase changed",
			"from", before.Status.Phase, "to", observed.Phase,
			"reason", observed.PhaseReason, "readyInstances", observed.ReadyInstances)
	}
	r.recordPhaseEvents(latest, before, observed, wasStoragePressured, wasStorageProtected)
	r.recordSemiSyncEvents(ctx, latest, semiSyncBefore)
	r.recordBinlogPurgeHeldEvent(latest, wasPurgeHeld)
	r.recordArchiveForkedEvent(latest, wasForked)
	r.recordTimelineTruncatedEvent(latest, observed.MariaDBTimeline)
	r.recordArchiveMovedEvent(latest, before)
	if err := r.Status().Patch(ctx, latest, client.MergeFrom(before)); err != nil {
		return err
	}
	r.onArchiveGap(ctx, latest, wasGapped)
	r.recordFailoverEvent(ctx, latest, before)
	if !wasBootstrapFailed && r.Recorder != nil &&
		apimeta.IsStatusConditionTrue(latest.Status.Conditions, mysqlv1alpha1.ConditionBootstrapFailed) {
		r.Recorder.Event(latest, corev1.EventTypeWarning, "BootstrapJobFailed",
			apimeta.FindStatusCondition(latest.Status.Conditions, mysqlv1alpha1.ConditionBootstrapFailed).Message)
	}
	return nil
}

// applyBootstrapFailedCondition reports failed bootstrap Jobs. It only runs on
// a full observation: the early status patches (plan failed, waiting for
// certificates) carry no Job view and must not clear it.
func (r *ClusterReconciler) applyBootstrapFailedCondition(latest *mysqlv1alpha1.Cluster, observed observedCluster) {
	cond := metav1.Condition{
		Type:               mysqlv1alpha1.ConditionBootstrapFailed,
		Status:             metav1.ConditionFalse,
		Reason:             "NoFailedBootstrapJobs",
		Message:            "No instance bootstrap Job has failed",
		ObservedGeneration: latest.Generation,
	}
	if failed := failedBootstrapJobs(observed.BootstrapJobs); len(failed) > 0 {
		cond.Status = metav1.ConditionTrue
		cond.Reason = failed[0].Reason
		cond.Message = bootstrapFailureReason(failed)
	}
	apimeta.SetStatusCondition(&latest.Status.Conditions, cond)
}

func (r *ClusterReconciler) applyContinuousArchivingCondition(latest *mysqlv1alpha1.Cluster, observed observedCluster) {
	if observed.ContinuousArchiving != nil {
		healthy := archivingHealthy(observed.ContinuousArchiving)
		reason := "Archiving"
		message := "Continuous binlog archiving is healthy"
		if !healthy {
			reason = "ArchivingDegraded"
			message = "Continuous binlog archiving is degraded: " + observed.ContinuousArchiving.LastFailureReason
		}
		apimeta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type:               conditionContinuousArchiving,
			Status:             conditionStatus(healthy),
			Reason:             reason,
			Message:            message,
			ObservedGeneration: latest.Generation,
		})
	}
}

// binlogPurgeHeldAfter is how long the purge gate may keep the same file before
// the BinlogPurgeHeld condition turns True. The replicas' positions it reads are
// refreshed every gtidPersistInterval, so holding the newest files for about
// that long is the steady state; three intervals means the floor stopped moving.
const binlogPurgeHeldAfter = 3 * gtidPersistInterval

// applyBinlogPurgeHeldCondition reports whether some instance has kept the purge
// gate from removing the same archived binlog for longer than
// binlogPurgeHeldAfter. That instance is down, stuck or far behind, and once the
// file reaches binlogExpireSeconds mysqld removes it anyway and the instance has
// to be re-cloned.
func applyBinlogPurgeHeldCondition(latest *mysqlv1alpha1.Cluster, now time.Time) {
	if !latest.IsArchivingEnabled() || !latest.IsPurgeAfterArchiveEnabled() {
		apimeta.RemoveStatusCondition(&latest.Status.Conditions, mysqlv1alpha1.ConditionBinlogPurgeHeld)
		return
	}
	condition := metav1.Condition{
		Type:               mysqlv1alpha1.ConditionBinlogPurgeHeld,
		Status:             metav1.ConditionFalse,
		Reason:             "Purging",
		Message:            "Every instance has applied the archived binary logs the purge gate may remove",
		ObservedGeneration: latest.Generation,
	}
	if ca := latest.Status.ContinuousArchiving; ca != nil && ca.PurgeHeldSince != nil && len(ca.PurgeHeldBy) > 0 {
		// The message carries the start time rather than the elapsed time, which
		// would change the status, and so write it, on every reconcile.
		if now.Sub(ca.PurgeHeldSince.Time) >= binlogPurgeHeldAfter {
			condition.Status = metav1.ConditionTrue
			condition.Reason = "ReplicasBehind"
			condition.Message = fmt.Sprintf(
				"Binary log purge held since %s by instances that have not applied it: %s",
				ca.PurgeHeldSince.UTC().Format(time.RFC3339), strings.Join(ca.PurgeHeldBy, ", "))
		}
	}
	apimeta.SetStatusCondition(&latest.Status.Conditions, condition)
}

// recordBinlogPurgeHeldEvent warns once when the purge gate starts holding.
func (r *ClusterReconciler) recordBinlogPurgeHeldEvent(latest *mysqlv1alpha1.Cluster, wasHeld bool) {
	if r.Recorder == nil || wasHeld {
		return
	}
	condition := apimeta.FindStatusCondition(latest.Status.Conditions, mysqlv1alpha1.ConditionBinlogPurgeHeld)
	if condition != nil && condition.Status == metav1.ConditionTrue {
		r.Recorder.Event(latest, corev1.EventTypeWarning, mysqlv1alpha1.ConditionBinlogPurgeHeld, condition.Message)
	}
}

// applyArchiveForkedCondition reports whether some archive segment holds
// transactions the surviving timeline never executed. It is kept apart from
// ContinuousArchiving: archiving keeps working, a fork can stay in the archive
// for the whole retention window, and a long-lived ContinuousArchiving=False
// would hide real archiving failures behind it.
func applyArchiveForkedCondition(latest *mysqlv1alpha1.Cluster) {
	if !latest.IsArchivingEnabled() {
		apimeta.RemoveStatusCondition(&latest.Status.Conditions, mysqlv1alpha1.ConditionArchiveForked)
		return
	}
	if latest.Status.ContinuousArchiving == nil {
		// No observation of the archive this pass (an early return of the
		// reconcile): nothing says the archive changed.
		return
	}
	condition := metav1.Condition{
		Type:               mysqlv1alpha1.ConditionArchiveForked,
		Status:             metav1.ConditionFalse,
		Reason:             "NoFork",
		Message:            "No archive segment holds transactions the surviving timeline disowned",
		ObservedGeneration: latest.Generation,
	}
	if ca := latest.Status.ContinuousArchiving; ca != nil && len(ca.ForkGTIDs) > 0 {
		condition.Status = metav1.ConditionTrue
		condition.Reason = "DisownedTransactionsArchived"
		condition.Message = fmt.Sprintf(
			"The binary-log archive holds transactions the surviving timeline never executed: %s. "+
				"Point-in-time recovery to a time or to the latest point leaves them out; "+
				"a targetGTID naming them recovers that branch", strings.Join(ca.ForkGTIDs, "; "))
	}
	apimeta.SetStatusCondition(&latest.Status.Conditions, condition)
}

// recordArchiveForkedEvent warns once when a fork is first reported.
func (r *ClusterReconciler) recordArchiveForkedEvent(latest *mysqlv1alpha1.Cluster, wasForked bool) {
	if r.Recorder == nil || wasForked {
		return
	}
	condition := apimeta.FindStatusCondition(latest.Status.Conditions, mysqlv1alpha1.ConditionArchiveForked)
	if condition != nil && condition.Status == metav1.ConditionTrue {
		r.Recorder.Event(latest, corev1.EventTypeWarning, mysqlv1alpha1.ConditionArchiveForked, condition.Message)
	}
}

func (r *ClusterReconciler) applyStoragePressureCondition(latest *mysqlv1alpha1.Cluster, observed observedCluster) {
	if observed.StorageObserved {
		reason := "BelowThreshold"
		if observed.StoragePressure {
			reason = "AboveThreshold"
		}
		apimeta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type:               conditionStoragePressure,
			Status:             conditionStatus(observed.StoragePressure),
			Reason:             reason,
			Message:            observed.StoragePressureReason,
			ObservedGeneration: latest.Generation,
		})
	}
}

// applyStorageReadOnlyCondition mirrors the StorageReadOnly signal (design/042)
// into a condition: true while any instance's storage-protection watchdog holds
// the server read-only. The condition exists only for clusters that opted in;
// disabling the spec stanza removes it. Like the StoragePressure message, the
// text names instances without live percentages so the condition does not churn
// on every write.
func (r *ClusterReconciler) applyStorageReadOnlyCondition(latest *mysqlv1alpha1.Cluster, observed observedCluster) {
	if !latest.ReadOnlyOnPressureEnabled() {
		apimeta.RemoveStatusCondition(&latest.Status.Conditions, conditionStorageReadOnly)
		return
	}
	engaged := len(observed.ReadOnlyProtectionEngaged) > 0
	reason := "InstancesWritable"
	message := "No instance's data volume is at the read-only threshold"
	if engaged {
		reason = "InstancesReadOnly"
		message = fmt.Sprintf("Storage protection holds the data volume at or above the read-only threshold; writes are paused on: %s",
			strings.Join(observed.ReadOnlyProtectionEngaged, ", "))
	}
	if observed.ReadOnlyProtectionObserved {
		apimeta.SetStatusCondition(&latest.Status.Conditions, metav1.Condition{
			Type:               conditionStorageReadOnly,
			Status:             conditionStatus(engaged),
			Reason:             reason,
			Message:            message,
			ObservedGeneration: latest.Generation,
		})
	}
}

func (r *ClusterReconciler) recordPhaseEvents(latest *mysqlv1alpha1.Cluster, before *mysqlv1alpha1.Cluster, observed observedCluster, wasStoragePressured, wasStorageProtected bool) {
	r.recordPhaseTransition(latest, before.Status.Phase, observed)
	if observed.Phase == topology.PhaseBlocked && latest.IsGroupReplication() &&
		latest.Status.GroupReplication != nil && !latest.Status.GroupReplication.HasQuorum {
		if r.Recorder != nil {
			r.Recorder.Event(latest, corev1.EventTypeWarning, "QuorumLost",
				"Group has lost quorum; manual recovery required")
		}
	}
	if observed.Phase == topology.PhaseFullOutage && before.Status.Phase != topology.PhaseFullOutage {
		if r.Recorder != nil {
			r.Recorder.Event(latest, corev1.EventTypeWarning, "FullOutage",
				"All members are down; re-bootstrapping the group from the most advanced member")
		}
	}
	if r.Recorder != nil && observed.StorageObserved {
		switch {
		case observed.StoragePressure && !wasStoragePressured:
			r.Recorder.Event(latest, corev1.EventTypeWarning, eventStoragePressure, observed.StoragePressureReason)
		case !observed.StoragePressure && wasStoragePressured:
			r.Recorder.Event(latest, corev1.EventTypeNormal, eventStoragePressureResolved,
				observed.StoragePressureReason)
		}
	}
	if r.Recorder != nil && latest.ReadOnlyOnPressureEnabled() {
		switch {
		case len(observed.ReadOnlyProtectionEngaged) > 0 && !wasStorageProtected:
			r.Recorder.Event(latest, corev1.EventTypeWarning, eventStorageReadOnly,
				fmt.Sprintf("Storage protection engaged; writes are paused on: %s",
					strings.Join(observed.ReadOnlyProtectionEngaged, ", ")))
		case len(observed.ReadOnlyProtectionEngaged) == 0 && wasStorageProtected:
			r.Recorder.Event(latest, corev1.EventTypeNormal, eventStorageReadOnlyReleased,
				"Storage protection released; writes resumed")
		}
	}
}

func (r *ClusterReconciler) recordFailoverEvent(ctx context.Context, latest *mysqlv1alpha1.Cluster, before *mysqlv1alpha1.Cluster) {
	if from, to, ok := r.topologyReconciler(latest).ObservedFailover(before, latest); ok {
		logf.FromContext(ctx).Info("Observed Group Replication failover", "from", from, "to", to)
		if r.Recorder != nil {
			r.Recorder.Eventf(latest, corev1.EventTypeNormal, eventFailoverObserved,
				"Observed Group Replication failover from %s to %s", from, to)
		}
	}
}

// gtidPersistInterval bounds how often the operator persists the gtid_executed
// snapshot when nothing else in the status is changing.
const gtidPersistInterval = 5 * time.Minute

// gtidSnapshotStale reports whether the persisted gtid_executed snapshot is old
// enough to be refreshed. A nil timestamp (never persisted) counts as stale.
func gtidSnapshotStale(updatedAt *metav1.Time) bool {
	return updatedAt == nil || time.Since(updatedAt.Time) >= gtidPersistInterval
}

// lagPersistInterval bounds how often the operator persists the heartbeat
// readings when nothing else in the status is changing. It is far shorter than
// gtidPersistInterval because the two snapshots are read by different things: the
// GTID positions are a fallback the operator consults once, after a primary has
// already died, and an old one is still sound. A lag reading is looked at by
// people, and one that is minutes old is worse than none at all, because nothing
// about it says so.
//
// Being under readyResync, it puts the real refresh cadence of a healthy cluster
// at one resync, so the cost is a small status patch every readyResync per
// cluster. That is the price of the readings being worth reading.
const lagPersistInterval = 15 * time.Second

// lagSnapshotStale reports whether the persisted heartbeat readings are old
// enough to be refreshed. A nil timestamp (never persisted) counts as stale.
func lagSnapshotStale(updatedAt *metav1.Time) bool {
	return updatedAt == nil || time.Since(updatedAt.Time) >= lagPersistInterval
}

func (r *ClusterReconciler) certificateStatus(
	ctx context.Context,
	cluster *mysqlv1alpha1.Cluster,
	plan clusterPlan,
) *mysqlv1alpha1.CertificatesStatus {
	if plan.ServerCASecretName == "" && plan.ClientCASecretName == "" && plan.ClientTLSSecret == "" {
		return nil
	}
	serverTLSSecret := plan.UserServerTLSSecret
	if serverTLSSecret == "" && plan.Instances > 0 {
		serverTLSSecret = plan.instanceFor(cluster, 1).ServerTLSSecret
	}
	status := &mysqlv1alpha1.CertificatesStatus{
		CertificatesConfiguration: mysqlv1alpha1.CertificatesConfiguration{
			ServerCASecret:       plan.ServerCASecretName,
			ServerTLSSecret:      serverTLSSecret,
			ClientCASecret:       plan.ClientCASecretName,
			ReplicationTLSSecret: plan.ClientTLSSecret,
		},
		Expirations: r.certificateExpirations(ctx, cluster, plan),
	}
	if len(status.Expirations) == 0 {
		status.Expirations = nil
	}
	return status
}

func (r *ClusterReconciler) certificateExpirations(
	ctx context.Context,
	cluster *mysqlv1alpha1.Cluster,
	plan clusterPlan,
) map[string]string {
	certNames := []string{plan.CAIssuer, cluster.Name + "-client"}
	for i := 1; i <= plan.Instances; i++ {
		certNames = append(certNames, plan.instanceFor(cluster, i).ServerCertName)
	}
	expirations := map[string]string{}
	for _, certName := range certNames {
		cert := &unstructured.Unstructured{}
		cert.SetGroupVersionKind(certificateGVK)
		if err := r.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: certName}, cert); err != nil {
			continue
		}
		notAfter, ok, _ := unstructured.NestedString(cert.Object, "status", "notAfter")
		if !ok || notAfter == "" {
			continue
		}
		secretName, ok, _ := unstructured.NestedString(cert.Object, "spec", "secretName")
		if !ok || secretName == "" {
			secretName = certName
		}
		expirations[secretName] = notAfter
	}
	return expirations
}

// recordPhaseTransition emits an Event only when the phase actually changes, so
// steady-state resyncs do not spam the event stream.
func (r *ClusterReconciler) recordPhaseTransition(cluster *mysqlv1alpha1.Cluster, previousPhase string, observed observedCluster) {
	if r.Recorder == nil || observed.Phase == previousPhase {
		return
	}
	eventType := corev1.EventTypeNormal
	if observed.Phase == topology.PhaseBlocked || observed.Phase == topology.PhaseDegraded ||
		observed.Phase == topology.PhaseFullOutage {
		eventType = corev1.EventTypeWarning
	}
	r.Recorder.Event(cluster, eventType, observed.Phase, observed.PhaseReason)
}

func conditionStatus(ok bool) metav1.ConditionStatus {
	if ok {
		return metav1.ConditionTrue
	}
	return metav1.ConditionFalse
}

// isQuorumLost reports whether a Group Replication cluster has lost quorum:
// the group was previously bootstrapped but the operator's view (online members
// vs the sticky ObservedViewMax — the largest view ever seen) shows fewer than
// a majority of the observed-max members ONLINE.
func isQuorumLost(cluster *mysqlv1alpha1.Cluster, observed observedCluster) bool {
	if !cluster.IsGroupReplication() {
		return false
	}
	gr := cluster.Status.GroupReplication
	if gr == nil || !gr.Bootstrapped {
		return false
	}
	if observed.GroupReplication == nil {
		// No member reports a group view. Treat as quorum-lost when the
		// group was previously observed at its full configured size or when
		// ObservedViewMax was reset to 0 during a recovery in flight — not
		// during initial bootstrap or scale-up where observation is still
		// converging. A bootstrapped group with ObservedViewMax=0 can only
		// happen after handleQuorumRecovery reset it; the cluster must
		// remain blocked until the re-formed group reports a healthy view.
		if gr.Bootstrapped && gr.ObservedViewMax == 0 {
			return true
		}
		return gr.ObservedViewMax >= cluster.Spec.Instances
	}
	// Use the sticky ObservedViewMax as the quorum denominator so that a
	// shrunken group (members expelled) is flagged as quorum-lost, while a
	// bootstrapping group that hasn't yet reached its full size uses the
	// actual view size. MergeStatus applies the same logic when persisting.
	denominator := gr.ObservedViewMax
	if denominator <= 0 {
		denominator = len(observed.GroupReplication.Members)
	}
	online := 0
	for _, m := range observed.GroupReplication.Members {
		if m.State == groupreplication.MemberStateOnline {
			online++
		}
	}
	return online*2 <= denominator
}

// isFullOutage reports whether a Group Replication cluster has lost quorum with
// no ONLINE member anywhere: a total outage where the group view is gone. This
// is the subset of quorum loss that force_members cannot fix (there is no live
// view to reset), so the group must be re-bootstrapped from its most advanced
// member. A partial quorum loss — some members still ONLINE — stays Blocked and
// recovers via force_members instead.
func isFullOutage(cluster *mysqlv1alpha1.Cluster, observed observedCluster) bool {
	if !cluster.IsGroupReplication() {
		return false
	}
	gr := cluster.Status.GroupReplication
	if gr == nil || !gr.Bootstrapped {
		return false
	}
	// A surviving ONLINE member means a partial quorum loss (force_members can
	// reset the live view), not a total outage.
	if observed.GroupReplication != nil {
		for _, m := range observed.GroupReplication.Members {
			if m.State == groupreplication.MemberStateOnline {
				return false
			}
		}
	}
	// The group view above is only reported when a member sees a majority of
	// ONLINE members. While a member rejoins a freshly re-bootstrapped group the
	// view is one ONLINE member and one RECOVERING, so none is reported, yet the
	// group exists. A member that reports itself ONLINE rules out a total outage.
	for _, status := range observed.StatusByInstance {
		if status != nil && status.GroupReplication != nil &&
			status.GroupReplication.State == groupreplication.MemberStateOnline {
			return false
		}
	}
	// No ONLINE member anywhere. Treat as a total outage only once the cluster was
	// established — during initial bootstrap the group legitimately has not formed
	// yet. This is keyed on establishment rather than the sticky ObservedViewMax so
	// the cluster stays in FullOutage for the whole recovery, including the window
	// after handleQuorumRecovery resets ObservedViewMax to 0 (which it does so the
	// re-formed, initially single-member group reads as quorate). Otherwise the
	// phase would flip out of FullOutage before the survivor re-forms the group,
	// abandoning the auto-recovery retry loop and the in-Pod stand-down.
	return cluster.IsEstablished()
}
