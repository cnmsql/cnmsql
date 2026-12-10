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
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/user"
	"github.com/cnmsql/cnmsql/pkg/pooler"
)

// fakePoolerControl is a PoolerControlClient that records calls. CreateUser
// adds the account to what ListUsers returns, like the real instance.
type fakePoolerControl struct {
	mu sync.Mutex

	users          []user.UserInfo
	listUsersCalls int
	listUsersErr   error
	created        []user.CreateUserRequest
	altered        []user.AlterUserRequest

	poolerUsers      *user.PoolerUsersResponse
	poolerUsersErr   error
	poolerUsersCalls []string

	// applied maps a pod IP to the hash its /applied endpoint returns; a
	// missing IP fails like an unreachable pod.
	applied map[string]string

	// onCall, when set, runs (without the lock) at the start of every call
	// with the method name.
	onCall func(method string)
}

func (f *fakePoolerControl) called(method string) {
	if f.onCall != nil {
		f.onCall(method)
	}
}

func (f *fakePoolerControl) ListPoolerUsers(_ context.Context, _ *mysqlv1alpha1.Cluster, instance string) (*user.PoolerUsersResponse, error) {
	f.called("ListPoolerUsers")
	f.mu.Lock()
	defer f.mu.Unlock()
	f.poolerUsersCalls = append(f.poolerUsersCalls, instance)
	if f.poolerUsersErr != nil {
		return nil, f.poolerUsersErr
	}
	if f.poolerUsers == nil {
		return &user.PoolerUsersResponse{}, nil
	}
	// A copy, so the reconciler dropping the users does not alter the fixture.
	out := &user.PoolerUsersResponse{
		Users:   append([]user.PoolerUser(nil), f.poolerUsers.Users...),
		Skipped: append([]user.PoolerSkippedUser(nil), f.poolerUsers.Skipped...),
	}
	return out, nil
}

func (f *fakePoolerControl) ListUsers(context.Context, *mysqlv1alpha1.Cluster, string) (*user.ListUsersResponse, error) {
	f.called("ListUsers")
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listUsersCalls++
	if f.listUsersErr != nil {
		return nil, f.listUsersErr
	}
	return &user.ListUsersResponse{Users: append([]user.UserInfo(nil), f.users...)}, nil
}

func (f *fakePoolerControl) CreateUser(_ context.Context, _ *mysqlv1alpha1.Cluster, _ string, req user.CreateUserRequest) error {
	f.called("CreateUser")
	f.mu.Lock()
	defer f.mu.Unlock()
	f.created = append(f.created, req)
	f.users = append(f.users, user.UserInfo{Name: req.Name, Host: req.Host})
	return nil
}

func (f *fakePoolerControl) AlterUser(_ context.Context, _ *mysqlv1alpha1.Cluster, _ string, req user.AlterUserRequest) error {
	f.called("AlterUser")
	f.mu.Lock()
	defer f.mu.Unlock()
	f.altered = append(f.altered, req)
	return nil
}

func (f *fakePoolerControl) PoolerApplied(_ context.Context, podIP string) (string, error) {
	f.called("PoolerApplied")
	f.mu.Lock()
	defer f.mu.Unlock()
	if hash, ok := f.applied[podIP]; ok {
		return hash, nil
	}
	return "", errors.New("connection refused")
}

// testClock is a settable clock for the reconciler's throttles.
type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func newTestClock(r *PoolerReconciler) *testClock {
	c := &testClock{now: time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)}
	r.now = c.Now
	return c
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// poolerTestCluster is the demo Cluster with demo-1 as its primary.
func poolerTestCluster() *mysqlv1alpha1.Cluster {
	cluster := baseCluster()
	cluster.UID = "cluster-uid"
	cluster.Spec.Instances = 2
	cluster.Status.CurrentPrimary = "demo-1"
	cluster.Status.TargetPrimary = "demo-1"
	return cluster
}

func poolerInstancePod(name, role string, ready bool) *corev1.Pod {
	pod := routingPod(name, role, ready)
	pod.Namespace = "default"
	pod.Labels[clusterLabel] = scheduledTestCluster
	return &pod
}

func poolerProxyPod(name, ip string, ready bool) *corev1.Pod {
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "default",
			Labels:    map[string]string{poolerLabel: testPoolerName},
		},
		Status: corev1.PodStatus{
			PodIP:      ip,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: status}},
		},
	}
}

func getPooler(t *testing.T, r *PoolerReconciler) *mysqlv1alpha1.Pooler {
	t.Helper()
	got := &mysqlv1alpha1.Pooler{}
	if err := r.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: testPoolerName}, got); err != nil {
		t.Fatal(err)
	}
	return got
}

func requireCondition(t *testing.T, p *mysqlv1alpha1.Pooler, condType string, status metav1.ConditionStatus, reason string) *metav1.Condition {
	t.Helper()
	cond := meta.FindStatusCondition(p.Status.Conditions, condType)
	if cond == nil || cond.Status != status || (reason != "" && cond.Reason != reason) {
		t.Fatalf("%s condition = %+v, want status %s reason %q", condType, cond, status, reason)
	}
	return cond
}

func TestPoolerStatusRoutingFromCluster(t *testing.T) {
	t.Parallel()
	cluster := poolerTestCluster()
	primary := poolerInstancePod("demo-1", rolePrimary, true)
	replica := poolerInstancePod("demo-2", roleReplica, true)
	lagging := poolerInstancePod("demo-3", roleReplica, false)
	r := poolerReconciler(t, basePooler(), cluster, primary, replica, lagging)

	reconcilePooler(t, r, basePooler())

	got := getPooler(t, r)
	want := computePoolerServers(cluster, []corev1.Pod{*primary, *replica, *lagging})
	if !reflect.DeepEqual(got.Status.Servers, want) {
		t.Errorf("servers = %+v\nwant %+v", got.Status.Servers, want)
	}
	requireCondition(t, got, mysqlv1alpha1.PoolerConditionWriterAvailable, metav1.ConditionTrue, "")
}

func TestPoolerStatusReplicaCluster(t *testing.T) {
	t.Parallel()
	cluster := poolerTestCluster()
	cluster.Spec.Replica = &mysqlv1alpha1.ReplicaClusterConfiguration{Enabled: new(true)}
	r := poolerReconciler(t, basePooler(), cluster,
		poolerInstancePod("demo-1", rolePrimary, true), poolerInstancePod("demo-2", roleReplica, true))

	reconcilePooler(t, r, basePooler())

	got := getPooler(t, r)
	requireCondition(t, got, mysqlv1alpha1.PoolerConditionWriterAvailable, metav1.ConditionFalse, "ReplicaCluster")
	for _, s := range got.Status.Servers {
		if s.Hostgroup == mysqlv1alpha1.PoolerHostgroupWriter {
			t.Errorf("replica cluster lists a writer: %+v", s)
		}
	}
}

func TestPoolerStatusWriterUnavailableReasons(t *testing.T) {
	t.Parallel()
	switchover := poolerTestCluster()
	switchover.Status.TargetPrimary = "demo-2"
	noPrimary := poolerTestCluster()
	noPrimary.Status.CurrentPrimary = ""
	noPrimary.Status.TargetPrimary = ""
	// A new Cluster names its first primary in targetPrimary before any
	// instance is primary: nothing is switching over.
	bootstrapping := poolerTestCluster()
	bootstrapping.Status.CurrentPrimary = ""
	bootstrapping.Status.TargetPrimary = "demo-1"
	for name, tc := range map[string]struct {
		cluster *mysqlv1alpha1.Cluster
		reason  string
	}{
		"switchover":    {switchover, "SwitchoverInProgress"},
		"no primary":    {noPrimary, "NoPrimary"},
		"bootstrapping": {bootstrapping, "NoPrimary"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := poolerReconciler(t, basePooler(), tc.cluster,
				poolerInstancePod("demo-1", rolePrimary, true), poolerInstancePod("demo-2", roleReplica, true))
			reconcilePooler(t, r, basePooler())
			requireCondition(t, getPooler(t, r), mysqlv1alpha1.PoolerConditionWriterAvailable, metav1.ConditionFalse, tc.reason)
		})
	}
}

func TestPoolerClusterNotFound(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	r := poolerReconciler(t, basePooler())

	reconcilePooler(t, r, basePooler())

	got := getPooler(t, r)
	requireCondition(t, got, mysqlv1alpha1.PoolerConditionReady, metav1.ConditionFalse, "ClusterNotFound")
	if len(got.Status.Servers) != 0 {
		t.Errorf("servers = %+v, want none", got.Status.Servers)
	}

	// The Cluster appears: the next reconcile replaces ClusterNotFound.
	if err := r.Create(ctx, poolerTestCluster()); err != nil {
		t.Fatal(err)
	}
	if err := r.Create(ctx, poolerInstancePod("demo-1", rolePrimary, true)); err != nil {
		t.Fatal(err)
	}
	reconcilePooler(t, r, basePooler())

	got = getPooler(t, r)
	cond := requireCondition(t, got, mysqlv1alpha1.PoolerConditionReady, metav1.ConditionFalse, "")
	if cond.Reason == "ClusterNotFound" {
		t.Errorf("Ready still ClusterNotFound after the Cluster appeared: %+v", cond)
	}
	if len(got.Status.Servers) == 0 {
		t.Error("servers empty after the Cluster appeared")
	}
	if err := r.Get(ctx, types.NamespacedName{Namespace: "default", Name: testPoolerName}, &appsv1.Deployment{}); err != nil {
		t.Errorf("deployment not created after the Cluster appeared: %v", err)
	}
}

func TestPoolerSkippedUsersFromPrimary(t *testing.T) {
	t.Parallel()
	const secretHash = "2441243030411E0F5D5E7E5C" //nolint:gosec // a fake hex hash
	control := &fakePoolerControl{poolerUsers: &user.PoolerUsersResponse{
		Users: []user.PoolerUser{{Name: "app", Plugin: "caching_sha2_password", AuthenticationStringHex: secretHash}},
		Skipped: []user.PoolerSkippedUser{
			{Name: "app2", Host: "10.%", Reason: mysqlv1alpha1.PoolerSkipHostNotWildcard},
		},
	}}
	r := poolerReconciler(t, basePooler(), poolerTestCluster(), poolerInstancePod("demo-1", rolePrimary, true))
	r.ControlClient = control
	clock := newTestClock(r)

	reconcilePooler(t, r, basePooler())

	got := getPooler(t, r)
	want := []mysqlv1alpha1.PoolerSkippedUser{{Name: "app2", Host: "10.%", Reason: mysqlv1alpha1.PoolerSkipHostNotWildcard}}
	if !reflect.DeepEqual(got.Status.SkippedUsers, want) {
		t.Errorf("skippedUsers = %+v, want %+v", got.Status.SkippedUsers, want)
	}
	if !reflect.DeepEqual(control.poolerUsersCalls, []string{"demo-1"}) {
		t.Errorf("ListPoolerUsers calls = %v, want the primary only", control.poolerUsersCalls)
	}
	requireCondition(t, got, mysqlv1alpha1.PoolerConditionUsersSynced, metav1.ConditionTrue, "")
	status, err := json.Marshal(got.Status)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(status), secretHash) || strings.Contains(string(status), `"app"`) {
		t.Errorf("status carries proxied users: %s", status)
	}

	control.mu.Lock()
	control.poolerUsersErr = errors.New("instance /pooler/users returned 503 Service Unavailable")
	control.mu.Unlock()
	clock.Advance(poolerUsersFetchInterval)
	reconcilePooler(t, r, basePooler())

	got = getPooler(t, r)
	cond := requireCondition(t, got, mysqlv1alpha1.PoolerConditionUsersSynced, metav1.ConditionFalse, "")
	if !strings.Contains(cond.Message, "503") {
		t.Errorf("UsersSynced message = %q, want the error", cond.Message)
	}
	if !reflect.DeepEqual(got.Status.SkippedUsers, want) {
		t.Errorf("skippedUsers after a failure = %+v, want the previous list kept", got.Status.SkippedUsers)
	}
}

func TestPoolerRoutingAppliedCompare(t *testing.T) {
	t.Parallel()
	two := int32(2)
	p := basePooler()
	p.Spec.Instances = &two
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: testPoolerName, Namespace: "default"},
		Status:     appsv1.DeploymentStatus{Replicas: 2, ReadyReplicas: 2},
	}
	control := &fakePoolerControl{}
	r := poolerReconciler(t, p, poolerTestCluster(), deploy,
		poolerInstancePod("demo-1", rolePrimary, true), poolerInstancePod("demo-2", roleReplica, true),
		poolerProxyPod("pooler-a", "10.0.0.1", true), poolerProxyPod("pooler-b", "10.0.0.2", true),
		poolerProxyPod("pooler-c", "10.0.0.3", false))
	r.ControlClient = control
	clock := newTestClock(r)

	reconcilePooler(t, r, p)
	got := getPooler(t, r)
	requireCondition(t, got, mysqlv1alpha1.PoolerConditionRoutingApplied, metav1.ConditionFalse, "Pending")
	requireCondition(t, got, mysqlv1alpha1.PoolerConditionReady, metav1.ConditionFalse, "")

	hash := pooler.RoutingHash(got.Status.Servers, &got.Spec)
	control.mu.Lock()
	control.applied = map[string]string{"10.0.0.1": hash, "10.0.0.2": hash}
	control.mu.Unlock()
	reconcilePooler(t, r, p)

	got = getPooler(t, r)
	requireCondition(t, got, mysqlv1alpha1.PoolerConditionRoutingApplied, metav1.ConditionTrue, "")
	requireCondition(t, got, mysqlv1alpha1.PoolerConditionReady, metav1.ConditionTrue, "")
	if got.Status.Instances != 2 || got.Status.ReadyInstances != 2 {
		t.Errorf("instances = %d/%d, want 2/2", got.Status.ReadyInstances, got.Status.Instances)
	}

	control.mu.Lock()
	control.applied["10.0.0.2"] = "stale"
	control.mu.Unlock()
	reconcilePooler(t, r, p)

	got = getPooler(t, r)
	cond := requireCondition(t, got, mysqlv1alpha1.PoolerConditionRoutingApplied, metav1.ConditionFalse, "Pending")
	if !strings.Contains(cond.Message, "pooler-b") || strings.Contains(cond.Message, "pooler-a") ||
		strings.Contains(cond.Message, "pooler-c") {
		t.Errorf("RoutingApplied message = %q, want only pooler-b", cond.Message)
	}
	requireCondition(t, got, mysqlv1alpha1.PoolerConditionReady, metav1.ConditionFalse, "")

	// Routing caught up, but the accounts could not be read: not Ready.
	control.mu.Lock()
	control.applied["10.0.0.2"] = hash
	control.poolerUsersErr = errors.New("instance /pooler/users returned 503 Service Unavailable")
	control.mu.Unlock()
	clock.Advance(poolerUsersFetchInterval)
	reconcilePooler(t, r, p)

	got = getPooler(t, r)
	requireCondition(t, got, mysqlv1alpha1.PoolerConditionRoutingApplied, metav1.ConditionTrue, "")
	requireCondition(t, got, mysqlv1alpha1.PoolerConditionReady, metav1.ConditionFalse, "UsersNotSynced")
}

func TestPoolerSkippedUsersThrottled(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	control := &fakePoolerControl{}
	r := poolerReconciler(t, basePooler(), poolerTestCluster(), poolerInstancePod("demo-1", rolePrimary, true))
	r.ControlClient = control
	clock := newTestClock(r)
	calls := func() int {
		control.mu.Lock()
		defer control.mu.Unlock()
		return len(control.poolerUsersCalls)
	}

	reconcilePooler(t, r, basePooler())
	reconcilePooler(t, r, basePooler())
	if got := calls(); got != 1 {
		t.Fatalf("ListPoolerUsers calls after two quick reconciles = %d, want 1", got)
	}

	// A DatabaseUser change bumps the annotation: read again at once.
	p := getPooler(t, r)
	p.Annotations = map[string]string{poolerSyncUsersAnnotation: "123"}
	if err := r.Update(ctx, p); err != nil {
		t.Fatal(err)
	}
	reconcilePooler(t, r, basePooler())
	if got := calls(); got != 2 {
		t.Fatalf("ListPoolerUsers calls after an annotation change = %d, want 2", got)
	}
	reconcilePooler(t, r, basePooler())
	if got := calls(); got != 2 {
		t.Fatalf("ListPoolerUsers calls after an unchanged reconcile = %d, want 2", got)
	}

	clock.Advance(poolerUsersFetchInterval)
	reconcilePooler(t, r, basePooler())
	if got := calls(); got != 3 {
		t.Fatalf("ListPoolerUsers calls after the interval = %d, want 3", got)
	}
}

func TestPoolerRequeueOnlyForStaleReadyPods(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	control := &fakePoolerControl{}
	// pooler-a is not ready (crashlooping): no fast requeue.
	r := poolerReconciler(t, basePooler(), poolerTestCluster(), poolerInstancePod("demo-1", rolePrimary, true),
		poolerProxyPod("pooler-a", "10.0.0.1", false))
	r.ControlClient = control
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: testPoolerName}}
	requeue := func() time.Duration {
		t.Helper()
		res, err := r.Reconcile(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		return res.RequeueAfter
	}

	if got := requeue(); got != poolerResyncInterval {
		t.Errorf("requeue with no ready pod = %v, want %v", got, poolerResyncInterval)
	}

	// A ready pod running a stale routing: poll it soon.
	pod := &corev1.Pod{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: "default", Name: "pooler-a"}, pod); err != nil {
		t.Fatal(err)
	}
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	if err := r.Status().Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if got := requeue(); got != poolerPendingResyncInterval {
		t.Errorf("requeue with a stale ready pod = %v, want %v", got, poolerPendingResyncInterval)
	}

	got := getPooler(t, r)
	control.mu.Lock()
	control.applied = map[string]string{"10.0.0.1": pooler.RoutingHash(got.Status.Servers, &got.Spec)}
	control.mu.Unlock()
	if got := requeue(); got != poolerResyncInterval {
		t.Errorf("requeue with every ready pod applied = %v, want %v", got, poolerResyncInterval)
	}
}

func TestDatabaseUserChangeAnnotatesPoolers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	same := basePooler()
	other := basePooler()
	other.Name = "pooler-other"
	other.Spec.Cluster.Name = "other"
	du := &mysqlv1alpha1.DatabaseUser{
		ObjectMeta: metav1.ObjectMeta{Name: "app", Namespace: "default"},
		Spec:       mysqlv1alpha1.DatabaseUserSpec{Cluster: mysqlv1alpha1.LocalObjectReference{Name: scheduledTestCluster}},
	}
	r := poolerReconciler(t, same, other, du)
	if err := r.Get(ctx, client.ObjectKeyFromObject(du), du); err != nil {
		t.Fatal(err)
	}

	r.annotatePoolersForDatabaseUser(ctx, du)

	got := &mysqlv1alpha1.Pooler{}
	if err := r.Get(ctx, client.ObjectKeyFromObject(same), got); err != nil {
		t.Fatal(err)
	}
	if v := got.Annotations[poolerSyncUsersAnnotation]; v == "" || v != du.ResourceVersion {
		t.Errorf("annotation on the cluster's Pooler = %q, want %q", v, du.ResourceVersion)
	}
	if err := r.Get(ctx, client.ObjectKeyFromObject(other), got); err != nil {
		t.Fatal(err)
	}
	if v, ok := got.Annotations[poolerSyncUsersAnnotation]; ok {
		t.Errorf("Pooler of another cluster annotated with %q", v)
	}
}

func TestPoolerWatchMaps(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	other := basePooler()
	other.Name = "pooler-other"
	other.Spec.Cluster.Name = "other"
	r := poolerReconciler(t, basePooler(), other)
	want := []string{testPoolerName}

	names := func(reqs []reconcile.Request) []string {
		out := make([]string, 0, len(reqs))
		for _, req := range reqs {
			out = append(out, req.Name)
		}
		return out
	}
	if got := names(r.poolersForCluster(ctx, poolerTestCluster())); !reflect.DeepEqual(got, want) {
		t.Errorf("poolersForCluster = %v, want %v", got, want)
	}
	if got := names(r.poolersForPod(ctx, poolerInstancePod("demo-1", rolePrimary, true))); !reflect.DeepEqual(got, want) {
		t.Errorf("poolersForPod = %v, want %v", got, want)
	}
	if got := r.poolersForPod(ctx, poolerProxyPod("pooler-a", "10.0.0.1", true)); len(got) != 0 {
		t.Errorf("poolersForPod(pod without cluster label) = %v, want none", got)
	}
}

func TestHTTPControlClientPoolerApplied(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/applied" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte("abc123\n"))
	}))
	t.Cleanup(server.Close)
	var dialed string
	c := &HTTPControlClient{}
	c.dialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		dialed = addr
		var d net.Dialer
		return d.DialContext(ctx, network, server.Listener.Addr().String())
	}

	hash, err := c.PoolerApplied(context.Background(), "10.1.2.3")
	if err != nil {
		t.Fatal(err)
	}
	if hash != "abc123" || dialed != "10.1.2.3:8081" {
		t.Errorf("PoolerApplied = %q (dialed %q)", hash, dialed)
	}

	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(failing.Close)
	c2 := &HTTPControlClient{}
	c2.dialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		var d net.Dialer
		return d.DialContext(ctx, network, failing.Listener.Addr().String())
	}
	if _, err := c2.PoolerApplied(context.Background(), "10.1.2.3"); err == nil {
		t.Error("PoolerApplied succeeded on a 503")
	}
}

// Routing follows the operator's decision within one watch event (design 046
// §4): status.servers and WriterAvailable are written before any call to the
// primary or the pooler pods, which may be slow or failing.
func TestPoolerRoutingPatchedBeforeControlCalls(t *testing.T) {
	t.Parallel()
	cluster := poolerTestCluster()
	primary := poolerInstancePod("demo-1", rolePrimary, true)
	r := poolerReconciler(t, basePooler(), cluster, primary, poolerProxyPod("pool-a", "10.0.0.1", true))
	failing := errors.New("primary unreachable")
	var mu sync.Mutex
	var seen []string
	control := &fakePoolerControl{listUsersErr: failing, poolerUsersErr: failing}
	control.onCall = func(method string) {
		got := getPooler(t, r)
		cond := meta.FindStatusCondition(got.Status.Conditions, mysqlv1alpha1.PoolerConditionWriterAvailable)
		mu.Lock()
		defer mu.Unlock()
		if len(got.Status.Servers) == 0 || cond == nil || cond.Status != metav1.ConditionTrue {
			seen = append(seen, method)
		}
	}
	r.ControlClient = control

	reconcilePooler(t, r, basePooler())

	if len(seen) > 0 {
		t.Fatalf("control calls before the routing was written: %v", seen)
	}
	if control.listUsersCalls == 0 || len(control.poolerUsersCalls) == 0 {
		t.Fatalf("expected the control client to be called (ListUsers %d, ListPoolerUsers %d)",
			control.listUsersCalls, len(control.poolerUsersCalls))
	}
}

// A primary that fails the monitor account check is not asked again on every
// reconcile.
func TestPoolerMonitorCheckFailureBacksOff(t *testing.T) {
	t.Parallel()
	cluster := poolerTestCluster()
	r := poolerReconciler(t, basePooler(), cluster, poolerInstancePod("demo-1", rolePrimary, true))
	clock := newTestClock(r)
	control := &fakePoolerControl{listUsersErr: errors.New("primary unreachable")}
	r.ControlClient = control

	reconcilePooler(t, r, basePooler())
	reconcilePooler(t, r, basePooler())
	if control.listUsersCalls != 1 {
		t.Fatalf("ListUsers calls = %d, want 1 within the backoff", control.listUsersCalls)
	}
	clock.Advance(poolerMonitorRetryInterval)
	reconcilePooler(t, r, basePooler())
	if control.listUsersCalls != 2 {
		t.Fatalf("ListUsers calls = %d, want 2 after the backoff", control.listUsersCalls)
	}
}

// The ready pooler pods are asked for their applied routing concurrently: one
// slow pod must not add its timeout to every other pod's.
func TestPoolerAppliedProbesConcurrent(t *testing.T) {
	t.Parallel()
	cluster := poolerTestCluster()
	const pods = 3
	objs := make([]client.Object, 0, 3+pods)
	objs = append(objs, basePooler(), cluster, poolerInstancePod("demo-1", rolePrimary, true))
	for i := range pods {
		objs = append(objs, poolerProxyPod("pool-"+string(rune('a'+i)), "10.0.0."+string(rune('1'+i)), true))
	}
	r := poolerReconciler(t, objs...)
	var inFlight sync.WaitGroup
	inFlight.Add(pods)
	all := make(chan struct{})
	go func() { inFlight.Wait(); close(all) }()
	control := &fakePoolerControl{}
	control.onCall = func(method string) {
		if method != "PoolerApplied" {
			return
		}
		inFlight.Done()
		select {
		case <-all:
		case <-time.After(5 * time.Second):
			t.Error("PoolerApplied probes ran one after another")
		}
	}
	r.ControlClient = control

	reconcilePooler(t, r, basePooler())
}
