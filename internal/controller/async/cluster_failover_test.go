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
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/internal/controller/topology"
	"github.com/cnmsql/cnmsql/pkg/engine"
)

// TestPrimaryUnhealthyReason pins the trigger reasons the failover log line
// reports. The action ("Failing over primary from=X to=Y") is useless without
// the cause: a Pod that is not ready, an instance manager that stopped
// answering, or an instance that no longer acts as primary are different
// incidents with different runbooks.
func TestPrimaryUnhealthyReason(t *testing.T) {
	t.Parallel()

	primary := drainPrimary
	for _, tc := range []struct {
		name     string
		observed topology.FailoverState
		want     string
	}{
		{
			name: "status endpoint unreachable",
			observed: topology.FailoverState{
				PrimaryName:   primary,
				InstanceNames: []string{primary, drainReplica},
				Instances: map[string]topology.FailoverInstance{
					drainReplica: {Ready: true, Replica: true},
				},
			},
			want: "instance manager status is unreachable",
		},
		{
			name: "pod not ready",
			observed: topology.FailoverState{
				PrimaryName:   primary,
				InstanceNames: []string{primary, drainReplica},
				Instances: map[string]topology.FailoverInstance{
					primary:      {Ready: false, Primary: true, Role: "primary"},
					drainReplica: {Ready: true, Replica: true},
				},
			},
			want: "pod is not ready",
		},
		{
			name: "pod terminating",
			observed: topology.FailoverState{
				PrimaryName:   primary,
				InstanceNames: []string{primary, drainReplica},
				Terminating:   []string{primary},
				Instances: map[string]topology.FailoverInstance{
					primary:      {Ready: true, Primary: true, Role: "primary"},
					drainReplica: {Ready: true, Replica: true},
				},
			},
			want: "pod is terminating",
		},
		{
			name: "role no longer primary",
			observed: topology.FailoverState{
				PrimaryName:   primary,
				InstanceNames: []string{primary, drainReplica},
				Instances: map[string]topology.FailoverInstance{
					primary:      {Ready: true, Primary: false, Role: "replica"},
					drainReplica: {Ready: true, Replica: true},
				},
			},
			want: "instance reports role replica, not primary",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := primaryUnhealthyReason(tc.observed)
			if got != tc.want {
				t.Fatalf("primaryUnhealthyReason = %q, want %q", got, tc.want)
			}
		})
	}
}

// switchoverState returns a FailoverState for the demote step of an in-flight
// switchover: the old primary has been demoted (read-only, lease released) while
// status.currentPrimary still names it, and the target is a healthy replica
// about to promote itself. This is the state a node drain produces between the
// demotion and the promotion, and it must not read as a dead primary.
const drainThird = "demo-3"

func switchoverState() topology.FailoverState {
	return topology.FailoverState{
		PrimaryName:   drainPrimary,
		InstanceNames: []string{drainPrimary, drainReplica},
		Terminating:   []string{drainPrimary},
		Instances: map[string]topology.FailoverInstance{
			drainPrimary: {Ready: true, Primary: false, Role: "replica"},
			drainReplica: {Ready: true, Replica: true, Role: "replica", SQLRunning: true, IORunning: true, GTID: "uuid:1-10"},
		},
	}
}

// switchoverCluster returns a Cluster with a planned switchover already in
// flight, as ReconcileDrainSwitchover leaves it.
func switchoverCluster() *mysqlv1alpha1.Cluster {
	cluster := testCluster()
	cluster.Status.CurrentPrimary = drainPrimary
	cluster.Status.TargetPrimary = drainReplica
	cluster.Status.Phase = topology.PhaseSwitchover
	return cluster
}

// midPromotionState is switchoverState with the target caught mid-Promote and a
// third, healthy replica the election can fall back to. Readiness gates on the
// replication threads, so the target reports a not-ready replica with its
// threads stopped (replication still configured, role not yet primary).
func midPromotionState() topology.FailoverState {
	state := switchoverState()
	state.InstanceNames = append(state.InstanceNames, drainThird)
	target := state.Instances[drainReplica]
	target.Ready = false
	target.IORunning = false
	target.SQLRunning = false
	state.Instances[drainReplica] = target
	state.Instances[drainThird] = topology.FailoverInstance{
		Ready: true, Replica: true, Role: "replica", SQLRunning: true, IORunning: true, GTID: "uuid:1-10",
	}
	return state
}

// TestReconcileFailoverDefersToInFlightSwitchover pins the race between the
// planned switchover path and the reactive failover path: once the switchover
// demotes the old primary, it reports a replica role with its lease released,
// which is indistinguishable from a failed primary. Failing over in that window
// stamps an emergency FailingOver over a planned handoff; the promotion
// machinery already owns the change.
func TestReconcileFailoverDefersToInFlightSwitchover(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := switchoverCluster()
	r, recorder := newDrainReconciler(t, cluster)

	result, err := r.ReconcileFailover(ctx, cluster, topology.FailoverRequest{
		Instances: 2,
		Observed:  switchoverState(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Handled {
		t.Fatal("expected failover to defer to the in-flight switchover")
	}

	got := &mysqlv1alpha1.Cluster{}
	if err := r.client.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: cluster.Name}, got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != topology.PhaseSwitchover {
		t.Fatalf("Phase = %q, want the in-flight switchover to keep the phase", got.Status.Phase)
	}
	if got.Status.PrimaryFailingSince != nil {
		t.Fatal("failover recorded the demoted primary as failing")
	}
	if got.Status.LastFailoverTimestamp != nil {
		t.Fatal("failover recorded a promotion during an in-flight switchover")
	}
	select {
	case ev := <-recorder.Events:
		t.Fatalf("expected no failover event during an in-flight switchover, got %q", ev)
	default:
	}
}

// TestReconcileFailoverConfirmsPastAStaleCluster pins the drain race the cache
// opens: the drain-switchover pass records targetPrimary, the kubelet stops the
// primary, and the next pass reads a Cluster from the cache that still lacks
// targetPrimary. Every guard passes on that copy; the uncached re-read before
// the fence must catch the handoff and yield instead of failing over on top of
// it.
func TestReconcileFailoverConfirmsPastAStaleCluster(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stored := switchoverCluster()
	r, recorder := newDrainReconciler(t, stored)

	stale := stored.DeepCopy()
	stale.Status.TargetPrimary = ""
	stale.Status.Phase = topology.PhaseReady
	state := switchoverState()
	state.Instances[drainPrimary] = topology.FailoverInstance{}

	result, err := r.ReconcileFailover(ctx, stale, topology.FailoverRequest{Instances: 2, Observed: state})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Handled || result.RequeueAfter == 0 {
		t.Fatalf("result = %+v, want the pass to yield and retry", result)
	}
	if stale.Status.TargetPrimary != drainReplica {
		t.Fatalf("TargetPrimary = %q, want the live status copied over", stale.Status.TargetPrimary)
	}

	got := &mysqlv1alpha1.Cluster{}
	if err := r.client.Get(ctx, types.NamespacedName{Namespace: stored.Namespace, Name: stored.Name}, got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != topology.PhaseSwitchover || got.Status.LastFailoverTimestamp != nil {
		t.Fatalf("phase = %q, lastFailover = %v; want the switchover left alone",
			got.Status.Phase, got.Status.LastFailoverTimestamp)
	}
	select {
	case ev := <-recorder.Events:
		t.Fatalf("expected no failover event, got %q", ev)
	default:
	}
}

// TestReconcileFailoverDefersWhenSwitchoverTargetAlreadyPromoted covers the
// tail of the same window: the target has promoted itself but
// status.currentPrimary still names the old primary. The switchover path waits
// for that catch-up; failover must not turn it into a Blocked incident.
func TestReconcileFailoverDefersWhenSwitchoverTargetAlreadyPromoted(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := switchoverCluster()
	state := switchoverState()
	target := state.Instances[drainReplica]
	target.Replica = false
	target.Primary = true
	target.Role = "primary"
	state.Instances[drainReplica] = target
	r, _ := newDrainReconciler(t, cluster)

	result, err := r.ReconcileFailover(ctx, cluster, topology.FailoverRequest{
		Instances: 2,
		Observed:  state,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Handled || result.Phase != nil {
		t.Fatalf("expected a clean deferral, got handled=%v phase=%v", result.Handled, result.Phase)
	}

	got := &mysqlv1alpha1.Cluster{}
	if err := r.client.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: cluster.Name}, got); err != nil {
		t.Fatal(err)
	}
	if got.Status.PrimaryFailingSince != nil {
		t.Fatal("failover recorded the demoted primary as failing")
	}
}

// TestReconcileFailoverDefersWhileSwitchoverTargetPromotes covers the window
// the target's in-Pod reconciler is mid-Promote. Readiness folds replication
// health in (Readyz fails while the threads are down or the source metadata is
// reset), so through the whole window the manager reports the target not-ready:
// a replica with its threads stopped after STOP REPLICA, then an unknown role
// with no replication at all after the reset, until the role flips to primary.
// That snapshot reads exactly like an unfit switchover target. The primary
// Lease the target acquires right before Promote is what distinguishes the
// machinery in motion from a stalled handoff; failing over here would move
// targetPrimary to another replica mid-handoff and stamp an emergency
// FailingOver over a planned drain switchover.
func TestReconcileFailoverDefersWhileSwitchoverTargetPromotes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := switchoverCluster()
	state := midPromotionState()
	r, recorder := newDrainReconciler(t, cluster, primaryLeaseFor(cluster, drainReplica, time.Now()))

	result, err := r.ReconcileFailover(ctx, cluster, topology.FailoverRequest{
		Instances: 3,
		Observed:  state,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Handled {
		t.Fatal("expected failover to defer while the switchover target is mid-promotion")
	}
	if result.Phase != nil && result.Phase.Phase == topology.PhaseFailingOver {
		t.Fatalf("Phase = %q, want no failover phase during the target's promotion", result.Phase.Phase)
	}
	select {
	case ev := <-recorder.Events:
		t.Fatalf("expected no failover event during the target's promotion, got %q", ev)
	default:
	}
}

// sourceGoneState is switchoverState once a drained primary has finished its
// preStop hook and shut down: it is no longer reporting, and the target's IO
// thread lost its source (Connecting, which reads as not running), so readiness
// fails. Its SQL thread is still draining the relay log, and it has not taken
// the primary Lease yet because it only does so once caught up. A third,
// healthy replica gives the election somewhere to go.
func sourceGoneState() topology.FailoverState {
	state := switchoverState()
	delete(state.Instances, drainPrimary)
	state.InstanceNames = append(state.InstanceNames, drainThird)
	target := state.Instances[drainReplica]
	target.Ready = false
	target.IORunning = false
	state.Instances[drainReplica] = target
	state.Instances[drainThird] = topology.FailoverInstance{
		Ready: true, Replica: true, Role: "replica", SQLRunning: true, IORunning: true, GTID: "uuid:1-10",
	}
	return state
}

// TestReconcileFailoverDefersWhileSwitchoverTargetDrainsRelay covers the window
// between the old primary going away and the target taking the lease. A
// drained primary shuts down as soon as it is demoted, which drops the target's
// IO thread before the target has caught up and acquired the lease. The target
// still promotes itself from there, so failing over in that window stamps an
// emergency FailingOver over a planned drain switchover.
func TestReconcileFailoverDefersWhileSwitchoverTargetDrainsRelay(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := switchoverCluster()
	started := metav1.Now()
	cluster.Status.TargetPrimaryTimestamp = &started
	r, recorder := newDrainReconciler(t, cluster)

	result, err := r.ReconcileFailover(ctx, cluster, topology.FailoverRequest{
		Instances: 3,
		Observed:  sourceGoneState(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Handled {
		t.Fatal("expected failover to defer while the switchover target drains its relay log")
	}
	select {
	case ev := <-recorder.Events:
		t.Fatalf("expected no failover event while the target drains its relay log, got %q", ev)
	default:
	}
}

// TestReconcileFailoverFiresWhenRelayDrainOutlastsMaxSwitchoverDelay bounds the
// relay-drain deferral the way the lease deferral is bounded: a target that
// never gets to promote must not hold off failover forever.
func TestReconcileFailoverFiresWhenRelayDrainOutlastsMaxSwitchoverDelay(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := switchoverCluster()
	cluster.Spec.MaxSwitchoverDelay = 30
	started := metav1.NewTime(time.Now().Add(-2 * time.Minute))
	cluster.Status.TargetPrimaryTimestamp = &started
	r, recorder := newDrainReconciler(t, cluster)

	result, err := r.ReconcileFailover(ctx, cluster, topology.FailoverRequest{
		Instances: 3,
		Observed:  sourceGoneState(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Handled {
		t.Fatal("expected failover to fire once maxSwitchoverDelay has passed on a stalled relay drain")
	}
	// The election may still pick the target: with its source gone, a replica
	// whose SQL thread runs is what every failover candidate looks like.
	if got := failedOverTo(t, ctx, r, cluster); got == "" {
		t.Fatal("expected the failover to record a target")
	}
	select {
	case <-recorder.Events:
	default:
		t.Fatal("expected a failover event to be recorded")
	}
}

// TestReconcileFailoverFiresWhenSwitchoverTargetLeaseExpired bounds the
// mid-promotion deferral from below: a promotion that fails before resetting
// its replica metadata wedges the target behind its own stopped SQL thread, so
// it stops renewing the lease it acquired for the promotion. Once the lease
// lapses, the machinery has visibly given up and failover must recover.
func TestReconcileFailoverFiresWhenSwitchoverTargetLeaseExpired(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := switchoverCluster()
	state := midPromotionState()
	expired := time.Now().Add(-2 * primaryLeaseDuration)
	r, recorder := newDrainReconciler(t, cluster, primaryLeaseFor(cluster, drainReplica, expired))

	result, err := r.ReconcileFailover(ctx, cluster, topology.FailoverRequest{
		Instances: 3,
		Observed:  state,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Handled {
		t.Fatal("expected failover to fire once the target's lease has expired")
	}
	if got := failedOverTo(t, ctx, r, cluster); got != drainThird {
		t.Fatalf("TargetPrimary = %q, want the election to pick %s", got, drainThird)
	}
	select {
	case <-recorder.Events:
	default:
		t.Fatal("expected a failover event to be recorded")
	}
}

// TestReconcileFailoverFiresWhenLeaseHeldByAnotherInstance pins the holder
// check: the deferral follows the lease's holder, not its mere existence. A
// lease naming some other instance says nothing about the target's promotion.
func TestReconcileFailoverFiresWhenLeaseHeldByAnotherInstance(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := switchoverCluster()
	state := midPromotionState()
	r, recorder := newDrainReconciler(t, cluster, primaryLeaseFor(cluster, drainThird, time.Now()))

	result, err := r.ReconcileFailover(ctx, cluster, topology.FailoverRequest{
		Instances: 3,
		Observed:  state,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Handled {
		t.Fatal("expected failover to fire when the lease is held by another instance")
	}
	if got := failedOverTo(t, ctx, r, cluster); got != drainThird {
		t.Fatalf("TargetPrimary = %q, want the election to pick %s", got, drainThird)
	}
	select {
	case <-recorder.Events:
	default:
		t.Fatal("expected a failover event to be recorded")
	}
}

// TestReconcileFailoverFiresWhenLeaseHeldPastMaxSwitchoverDelay bounds the
// mid-promotion deferral from above: a promotion that fails after resetting
// its replica metadata retries and renews the lease forever, so lease expiry
// never comes. maxSwitchoverDelay, measured from targetPrimaryTimestamp, ends
// the wait — and failing over is the recovery, because once targetPrimary
// moves away the stuck instance goes down the follow path.
func TestReconcileFailoverFiresWhenLeaseHeldPastMaxSwitchoverDelay(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := switchoverCluster()
	cluster.Spec.MaxSwitchoverDelay = 30
	started := metav1.NewTime(time.Now().Add(-2 * time.Minute))
	cluster.Status.TargetPrimaryTimestamp = &started
	state := midPromotionState()
	r, recorder := newDrainReconciler(t, cluster, primaryLeaseFor(cluster, drainReplica, time.Now()))

	result, err := r.ReconcileFailover(ctx, cluster, topology.FailoverRequest{
		Instances: 3,
		Observed:  state,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Handled {
		t.Fatal("expected failover to fire once maxSwitchoverDelay has passed on a lease-held promotion")
	}
	if got := failedOverTo(t, ctx, r, cluster); got != drainThird {
		t.Fatalf("TargetPrimary = %q, want the election to pick %s", got, drainThird)
	}
	select {
	case <-recorder.Events:
	default:
		t.Fatal("expected a failover event to be recorded")
	}
}

// failedOverTo reads back the Cluster and returns the target the failover
// recorded, so the firing tests can assert the election moved targetPrimary.
func failedOverTo(t *testing.T, ctx context.Context, r *Reconciler, cluster *mysqlv1alpha1.Cluster) string {
	t.Helper()
	got := &mysqlv1alpha1.Cluster{}
	if err := r.client.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: cluster.Name}, got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != topology.PhaseFailingOver {
		t.Fatalf("Phase = %q, want %q", got.Status.Phase, topology.PhaseFailingOver)
	}
	return got.Status.TargetPrimary
}

// TestReconcileFailoverFiresWhenSwitchoverTargetUnfit makes sure the deferral
// is bounded: when the switchover target itself is gone, the switchover cannot
// complete and failover must stay free to elect another replica.
func TestReconcileFailoverFiresWhenSwitchoverTargetUnfit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := switchoverCluster()
	state := switchoverState()
	state.InstanceNames = append(state.InstanceNames, drainThird)
	// The switchover target is gone; another replica is healthy and caught up.
	state.Instances[drainReplica] = topology.FailoverInstance{Ready: false}
	state.Instances[drainThird] = topology.FailoverInstance{
		Ready: true, Replica: true, Role: "replica", SQLRunning: true, IORunning: true, GTID: "uuid:1-10",
	}
	r, recorder := newDrainReconciler(t, cluster)

	result, err := r.ReconcileFailover(ctx, cluster, topology.FailoverRequest{
		Instances: 3,
		Observed:  state,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Handled {
		t.Fatal("expected failover to proceed when the switchover target is unfit")
	}

	got := &mysqlv1alpha1.Cluster{}
	if err := r.client.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: cluster.Name}, got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != topology.PhaseFailingOver {
		t.Fatalf("Phase = %q, want %q", got.Status.Phase, topology.PhaseFailingOver)
	}
	if got.Status.TargetPrimary != drainThird {
		t.Fatalf("TargetPrimary = %q, want the election to pick %s", got.Status.TargetPrimary, drainThird)
	}
	select {
	case <-recorder.Events:
	default:
		t.Fatal("expected a failover event to be recorded")
	}
}

// TestReconcileFailoverFiresWhenSwitchoverTargetDiverged pins the other escape
// hatch: a diverged target never promotes (the in-Pod reconciler refuses), so
// deferring on it would strand the cluster with no writable primary. The
// failover path must keep ownership and refuse loudly instead.
func TestReconcileFailoverFiresWhenSwitchoverTargetDiverged(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := switchoverCluster()
	state := switchoverState()
	state.Diverged = []string{drainReplica}
	r, _ := newDrainReconciler(t, cluster)

	result, err := r.ReconcileFailover(ctx, cluster, topology.FailoverRequest{
		Instances: 2,
		Observed:  state,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Handled {
		t.Fatal("expected failover to keep ownership of a diverged target")
	}
	if result.Phase == nil || result.Phase.Phase != topology.PhaseBlocked {
		t.Fatalf("Phase = %v, want %q", result.Phase, topology.PhaseBlocked)
	}
}

// deadPrimaryState returns a FailoverState whose primary has dropped out of
// the instance statuses while a healthy, caught-up replica survives — the
// state that would otherwise fire an automatic failover.
func deadPrimaryState() topology.FailoverState {
	return topology.FailoverState{
		PrimaryName:   drainPrimary,
		InstanceNames: []string{drainPrimary, drainReplica},
		Instances: map[string]topology.FailoverInstance{
			drainReplica: {Ready: true, Replica: true, Role: "replica", SQLRunning: true, IORunning: true, GTID: "uuid:1-10"},
		},
	}
}

// TestReconcileFailoverDisabledRefusesToPromote pins spec.enableFailover=false:
// a failed primary is never replaced. The refusal must not claim the reconcile
// pass (Handled=false, so the pass can still recreate the failed primary's Pod
// and it can recover in place), must report Blocked with the switch named in
// the reason, and must leave every promotion marker untouched.
func TestReconcileFailoverDisabledRefusesToPromote(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := drainCluster()
	cluster.Spec.EnableFailover = new(false)
	primaryPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: drainPrimary, Namespace: cluster.Namespace}}
	r, recorder := newDrainReconciler(t, cluster, primaryPod)

	result, err := r.ReconcileFailover(ctx, cluster, topology.FailoverRequest{
		Instances: 2,
		Observed:  deadPrimaryState(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Handled {
		t.Fatal("a disabled failover must not claim the reconcile pass; the failed primary's Pod still needs recreating")
	}
	if result.Phase == nil || result.Phase.Phase != topology.PhaseBlocked {
		t.Fatalf("Phase = %v, want %q", result.Phase, topology.PhaseBlocked)
	}
	if result.Phase != nil && !strings.Contains(result.Phase.Reason, "enableFailover") {
		t.Fatalf("PhaseReason = %q, want it to name spec.enableFailover", result.Phase.Reason)
	}

	got := &mysqlv1alpha1.Cluster{}
	if err := r.client.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: cluster.Name}, got); err != nil {
		t.Fatal(err)
	}
	if got.Status.TargetPrimary != drainPrimary {
		t.Fatalf("TargetPrimary = %q, want a disabled failover to leave the primary in place", got.Status.TargetPrimary)
	}
	if got.Status.LastFailoverTimestamp != nil {
		t.Fatal("a disabled failover must not record a promotion")
	}
	if got.Status.PrimaryFailingSince != nil {
		t.Fatal("a disabled failover must not start the failoverDelay countdown")
	}
	pod := &corev1.Pod{}
	if err := r.client.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: drainPrimary}, pod); err != nil {
		t.Fatalf("the failed primary's Pod must survive a disabled failover: %v", err)
	}
	select {
	case ev := <-recorder.Events:
		t.Fatalf("expected no failover event, got %q", ev)
	default:
	}
}

// TestReconcileFailoverDisabledDefersToInFlightSwitchover keeps the switches
// independent: manual switchover still works with failover disabled, and while
// a planned handoff is in flight the disabled-failover gate must not stamp
// Blocked over it — a planned handoff is not a Blocked incident.
func TestReconcileFailoverDisabledDefersToInFlightSwitchover(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := switchoverCluster()
	cluster.Spec.EnableFailover = new(false)
	r, _ := newDrainReconciler(t, cluster)

	result, err := r.ReconcileFailover(ctx, cluster, topology.FailoverRequest{
		Instances: 2,
		Observed:  switchoverState(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Handled || result.Phase != nil {
		t.Fatalf("expected a clean deferral while a switchover is in flight, got handled=%v phase=%v", result.Handled, result.Phase)
	}
}

// fencedPrimaryState is the state a manual fence produces when the primary's
// manager misses the operator's status poll: the fence annotation is on the
// Pod (so the observation reports the instance fenced), but the control API
// timed out, leaving the primary absent from the instance statuses. The
// replica is healthy and caught up. This is the state a single overloaded
// status poll produces in the window between the annotation and the fence ack.
func fencedPrimaryState() topology.FailoverState {
	return topology.FailoverState{
		PrimaryName:   drainPrimary,
		InstanceNames: []string{drainPrimary, drainReplica},
		Fenced:        []string{drainPrimary},
		Instances: map[string]topology.FailoverInstance{
			drainReplica: {Ready: true, Replica: true, Role: "replica", SQLRunning: true, IORunning: true, GTID: "uuid:1-10"},
		},
	}
}

// fencedPrimaryCluster is the cluster in the same window, with the primary's
// Pod carrying the fence annotation.
func fencedPrimaryCluster() *mysqlv1alpha1.Cluster {
	cluster := drainCluster()
	return cluster
}

func annotatedPrimaryPod(cluster *mysqlv1alpha1.Cluster, name string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name:        name,
		Namespace:   cluster.Namespace,
		Annotations: map[string]string{"cnmsql.cnmsql.co/fencing": "true"},
	}}
}

// TestReconcileFailoverLeavesAFencePendingOnThePrimary pins the fence/failover
// race: a transient status failure (or a lease between renewals) makes the
// fenced-but-running primary read as dead, and with failoverDelay 0 the
// emergency path fires on the very pass that should have acknowledged the
// fence. Promoting in that window deletes the annotated Pod, so the manual
// fence loses its annotation and can never be acknowledged in
// status.fencedInstances — the exact failure the archive-fork e2e specs hit.
func TestReconcileFailoverLeavesAFencePendingOnThePrimary(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := fencedPrimaryCluster()
	primaryPod := annotatedPrimaryPod(cluster, drainPrimary)
	replicaPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: drainReplica, Namespace: cluster.Namespace}}
	// The lease is held by the primary but between renewals, as the 15s lease
	// renewed on the role reconciler's slower cadence routinely is.
	lease := primaryLeaseFor(cluster, drainPrimary, time.Now().Add(-20*time.Second))
	r, recorder := newDrainReconciler(t, cluster, primaryPod, replicaPod, lease)

	result, err := r.ReconcileFailover(ctx, cluster, topology.FailoverRequest{
		Instances: 2,
		Observed:  fencedPrimaryState(),
	})
	if err != nil {
		t.Fatal(err)
	}

	got := &mysqlv1alpha1.Cluster{}
	if err := r.client.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: cluster.Name}, got); err != nil {
		t.Fatal(err)
	}
	if got.Status.TargetPrimary == drainReplica {
		t.Fatal("failover promoted while the primary's manual fence was still pending")
	}
	if got.Status.LastFailoverTimestamp != nil {
		t.Fatal("failover recorded a promotion while the fence was still pending")
	}
	if result.Handled {
		t.Fatal("the fence is not an outage; failover must leave the pass to the fence ack")
	}
	select {
	case ev := <-recorder.Events:
		t.Fatalf("expected no failover event while the fence is pending, got %q", ev)
	default:
	}
}

// TestReconcileFailoverKeepsAnAcknowledgedFencedPrimaryPod pins what happens
// once the fence is acknowledged: the in-Pod reconciler has stopped mysqld and
// released the lease, so the primary is genuinely down and failover promotes.
// It must not delete the old primary's Pod on the way: the fence already did
// what the deletion is for, and the recreated Pod would come back without the
// annotation, silently lifting a fence the user asked to hold.
func TestReconcileFailoverKeepsAnAcknowledgedFencedPrimaryPod(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := fencedPrimaryCluster()
	cluster.Status.FencedInstances = []string{drainPrimary}
	primaryPod := annotatedPrimaryPod(cluster, drainPrimary)
	replicaPod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: drainReplica, Namespace: cluster.Namespace}}
	r, _ := newDrainReconciler(t, cluster, primaryPod, replicaPod)

	if _, err := r.ReconcileFailover(ctx, cluster, topology.FailoverRequest{
		Instances: 2,
		Observed:  fencedPrimaryState(),
	}); err != nil {
		t.Fatal(err)
	}

	got := &mysqlv1alpha1.Cluster{}
	if err := r.client.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: cluster.Name}, got); err != nil {
		t.Fatal(err)
	}
	if got.Status.TargetPrimary != drainReplica {
		t.Fatalf("expected failover to promote %s once the fence is acknowledged, targetPrimary is %q",
			drainReplica, got.Status.TargetPrimary)
	}
	pod := &corev1.Pod{}
	if err := r.client.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: drainPrimary}, pod); err != nil {
		t.Fatalf("the fenced primary's Pod must survive the failover: %v", err)
	}
	if pod.Annotations["cnmsql.cnmsql.co/fencing"] != "true" {
		t.Fatal("the fenced primary's Pod lost its fence annotation")
	}
}

// disownedCandidateState is the failover the incident produced: the old primary
// came back while its successor was down, so it reads as a healthy replica, and
// it is the most advanced one — its extra transaction is the one the archive
// disowned. demo-2 is the clean replica that must be elected instead.
func disownedCandidateState() topology.FailoverState {
	return topology.FailoverState{
		PrimaryName:   "demo-0",
		InstanceNames: []string{"demo-0", "demo-1", "demo-2"},
		Instances: map[string]topology.FailoverInstance{
			"demo-1": {Ready: true, Replica: true, Role: "replica", SQLRunning: true, GTID: oldPrimaryUUID + ":1-219"},
			"demo-2": {Ready: true, Replica: true, Role: "replica", SQLRunning: true, GTID: oldPrimaryUUID + ":1-218"},
		},
	}
}

// TestSelectFailoverCandidateBlocksWhenTheOnlyCandidateHoldsADisownedTransaction
// is the belt-and-braces guard behind the divergence observation: a returning
// old primary that reports as primary during its demotion window can blind the
// observation for one pass, so the election must refuse a candidate whose
// executed set intersects the archive's disowned set on its own.
func TestSelectFailoverCandidateBlocksWhenTheOnlyCandidateHoldsADisownedTransaction(t *testing.T) {
	t.Parallel()
	observed := topology.FailoverState{
		PrimaryName:   "demo-2",
		InstanceNames: []string{"demo-1", "demo-2"},
		Instances: map[string]topology.FailoverInstance{
			"demo-1": {Ready: true, Replica: true, Role: "replica", SQLRunning: true, GTID: oldPrimaryUUID + ":1-219"},
		},
	}
	elected := SelectFailoverCandidate(Election{
		Observed: observed,
		GTID:     engine.MustForFlavor(engine.FlavorMySQL).GTID(),
		Disowned: disownedSet(engine.FlavorMySQL, oldPrimaryUUID+":219"),
	})
	if elected.Name != "" {
		t.Fatalf("candidate = %q, want no election: it holds a transaction the archive disowned", elected.Name)
	}
	if elected.Reason != "every replica candidate has diverged from the failed primary (errant transactions); manual recovery required" {
		t.Fatalf("reason = %q, want the errant-transactions block reason", elected.Reason)
	}
}

func TestSelectFailoverCandidateExcludesACandidateHoldingADisownedTransaction(t *testing.T) {
	t.Parallel()
	elected := SelectFailoverCandidate(Election{
		Observed: disownedCandidateState(),
		GTID:     engine.MustForFlavor(engine.FlavorMySQL).GTID(),
		Disowned: disownedSet(engine.FlavorMySQL, oldPrimaryUUID+":219"),
	})
	if elected.Name != "demo-2" {
		t.Fatalf("candidate = %q (reason %q), want demo-2: demo-1 holds a transaction the archive disowned",
			elected.Name, elected.Reason)
	}
}

// TestSelectFailoverCandidateExcludesADisownedTransactionInTheRelayLog covers a
// replica that pulled the dead branch from the returning old primary but has
// not applied it yet: the applier drains the relay log before promotion, so
// the disowned transaction would still run on the new primary.
func TestSelectFailoverCandidateExcludesADisownedTransactionInTheRelayLog(t *testing.T) {
	t.Parallel()
	observed := disownedCandidateState()
	observed.Instances["demo-1"] = topology.FailoverInstance{
		Ready: true, Replica: true, Role: "replica", SQLRunning: true,
		GTID: oldPrimaryUUID + ":1-218", RetrievedGTID: oldPrimaryUUID + ":1-219",
	}
	elected := SelectFailoverCandidate(Election{
		Observed: observed,
		GTID:     engine.MustForFlavor(engine.FlavorMySQL).GTID(),
		Disowned: disownedSet(engine.FlavorMySQL, oldPrimaryUUID+":219"),
	})
	if elected.Name != "demo-2" {
		t.Fatalf("candidate = %q (reason %q), want demo-2: demo-1 retrieved a transaction the archive disowned",
			elected.Name, elected.Reason)
	}
}

// TestSelectFailoverCandidateWithAnEmptyDisownedSetElectsAsBefore pins the
// clusters without an archive: an empty disowned set must leave the election
// exactly as it was.
func TestSelectFailoverCandidateWithAnEmptyDisownedSetElectsAsBefore(t *testing.T) {
	t.Parallel()
	elected := SelectFailoverCandidate(Election{
		Observed: disownedCandidateState(),
		GTID:     engine.MustForFlavor(engine.FlavorMySQL).GTID(),
	})
	if elected.Name != "demo-1" {
		t.Fatalf("candidate = %q (reason %q), want demo-1: an empty disowned set must not change the election",
			elected.Name, elected.Reason)
	}
}

// TestDisownedSet pins what the guards apply: nothing on MariaDB, whose
// recorded set is a positional range, and nothing for a set the parser cannot
// read, because a promotion refusal on a corrupt record could strand a cluster
// with no primary.
func TestDisownedSet(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		flavor engine.Flavor
		raw    string
		want   string
	}{
		"mysql":       {engine.FlavorMySQL, oldPrimaryUUID + ":219", oldPrimaryUUID + ":219"},
		"empty":       {engine.FlavorMySQL, "", ""},
		"unparseable": {engine.FlavorMySQL, "not-a-gtid-set", ""},
		"mariadb":     {engine.FlavorMariaDB, "0-1-219..0-1-225", ""},
		// The flavor decides, not whether the value happens to parse.
		"mariadb, parseable as mysql": {engine.FlavorMariaDB, oldPrimaryUUID + ":219", ""},
	} {
		got := disownedSet(tc.flavor, tc.raw)
		if (got == nil) != (tc.want == "") || (got != nil && !strings.EqualFold(got.String(), tc.want)) {
			t.Errorf("%s: disownedSet = %v, want %q", name, got, tc.want)
		}
	}
}

// TestReconcileFailoverBlocksWhenTheOnlyCandidateHoldsADisownedTransaction
// wires the guard end to end: the disowned set travels with the request into
// the election, so the refusal reports Blocked with the errant-transactions
// reason rather than promoting the dead branch.
func TestReconcileFailoverBlocksWhenTheOnlyCandidateHoldsADisownedTransaction(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := drainCluster()
	r, recorder := newDrainReconciler(t, cluster)
	observed := deadPrimaryState()
	observed.Instances[drainReplica] = topology.FailoverInstance{
		Ready: true, Replica: true, Role: "replica", SQLRunning: true, IORunning: true,
		GTID: oldPrimaryUUID + ":1-219",
	}

	result, err := r.ReconcileFailover(ctx, cluster, topology.FailoverRequest{
		Instances:     2,
		Observed:      observed,
		DisownedGTIDs: oldPrimaryUUID + ":219",
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Handled {
		t.Fatal("a refused failover must not claim the reconcile pass; the failed primary's Pod still needs recreating")
	}
	if result.Phase == nil || result.Phase.Phase != topology.PhaseBlocked {
		t.Fatalf("Phase = %v, want %q", result.Phase, topology.PhaseBlocked)
	}
	if result.Phase != nil && !strings.Contains(result.Phase.Reason, "errant transactions") {
		t.Fatalf("PhaseReason = %q, want it to name the errant transactions", result.Phase.Reason)
	}

	got := &mysqlv1alpha1.Cluster{}
	if err := r.client.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: cluster.Name}, got); err != nil {
		t.Fatal(err)
	}
	if got.Status.TargetPrimary != drainPrimary {
		t.Fatalf("TargetPrimary = %q, want the dead-branch holder left unpromoted", got.Status.TargetPrimary)
	}
	select {
	case ev := <-recorder.Events:
		t.Fatalf("expected no failover event, got %q", ev)
	default:
	}
}
