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
	"sync"
	"time"

	monitoringv1 "github.com/prometheus-operator/prometheus-operator/pkg/apis/monitoring/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/user"
)

// poolerReasonClusterNotFound is the Ready reason of a Pooler whose Cluster
// does not exist.
const poolerReasonClusterNotFound = "ClusterNotFound"

const (
	// poolerResyncInterval re-reads the skipped users and the pods' applied
	// routing besides the watches.
	poolerResyncInterval = 30 * time.Second
	// poolerPendingResyncInterval is used while a ready pod runs a stale
	// routing: pods report it over HTTP, which no watch sees.
	poolerPendingResyncInterval = 5 * time.Second
	// poolerMaxConcurrentReconciles lets one Pooler waiting on an unreachable
	// primary or pod not hold back the routing of the others.
	poolerMaxConcurrentReconciles = 4
)

// PoolerControlClient is what the Pooler controller needs from the instance
// control API and the pooler pods.
type PoolerControlClient interface {
	// ListPoolerUsers reads GET /pooler/users. Only its skipped list may be
	// kept: the users carry password hashes.
	ListPoolerUsers(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName string) (*user.PoolerUsersResponse, error)
	ListUsers(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName string) (*user.ListUsersResponse, error)
	CreateUser(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName string, req user.CreateUserRequest) error
	AlterUser(ctx context.Context, cluster *mysqlv1alpha1.Cluster, instanceName string, req user.AlterUserRequest) error
	// PoolerApplied returns the routing hash a pooler pod last applied.
	PoolerApplied(ctx context.Context, podIP string) (string, error)
}

// PoolerReconciler reconciles a Pooler object: a ProxySQL Deployment in front
// of one Cluster, with its Service, identity, certificates and admin Secret
// (design 046).
type PoolerReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder

	// OperatorImageName is the image the bootstrap-controller init container
	// copies the manager binary from.
	OperatorImageName string
	// PoolerImageName is the ProxySQL image used when spec.imageName is empty.
	PoolerImageName string
	// ControlClient talks to the instances and the pooler pods; an
	// HTTPControlClient when nil.
	ControlClient PoolerControlClient

	// podMonitorAvailable records whether the Prometheus Operator PodMonitor
	// CRD is installed; detected once in SetupWithManager.
	podMonitorAvailable bool

	// now replaces time.Now in tests.
	now func() time.Time

	// stateMu guards the in-memory throttles below, which bound how often a
	// reconcile reaches the primary.
	stateMu sync.Mutex
	// usersFetched is the last /pooler/users fetch per Pooler UID.
	usersFetched map[types.UID]poolerUsersFetch
	// monitorChecked is the last monitor account attempt per Cluster UID.
	monitorChecked map[types.UID]poolerMonitorCheck
}

// poolerMonitorCheck is when the monitor account was last checked on the
// primary, and whether that attempt failed.
type poolerMonitorCheck struct {
	at     time.Time
	failed bool
}

// poolerUsersFetch is when the skipped users of a Pooler were last fetched,
// and the sync-users annotation at that time.
type poolerUsersFetch struct {
	pooler     types.NamespacedName
	at         time.Time
	annotation string
}

// +kubebuilder:rbac:groups=mysql.cnmsql.co,resources=poolers,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=mysql.cnmsql.co,resources=poolers/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=mysql.cnmsql.co,resources=poolers/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=services;serviceaccounts;secrets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=roles;rolebindings,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=monitoring.coreos.com,resources=podmonitors,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=cert-manager.io,resources=certificates,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups=mysql.cnmsql.co,resources=clusters,verbs=get;list;watch
// +kubebuilder:rbac:groups=mysql.cnmsql.co,resources=databaseusers,verbs=get;list;watch

// Reconcile drives a Pooler's owned resources to match its spec.
func (r *PoolerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	pooler := &mysqlv1alpha1.Pooler{}
	if err := r.Get(ctx, req.NamespacedName, pooler); err != nil {
		if apierrors.IsNotFound(err) {
			r.forgetPooler(req.NamespacedName)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !pooler.DeletionTimestamp.IsZero() {
		r.forgetPooler(req.NamespacedName)
		return ctrl.Result{}, nil
	}
	// Objects read from the API server carry the CRD defaults already; this
	// only matters for objects that bypassed them. The spec is never written
	// back.
	pooler.SetDefaults()

	cluster := &mysqlv1alpha1.Cluster{}
	err := r.Get(ctx, types.NamespacedName{Namespace: pooler.Namespace, Name: pooler.Spec.Cluster.Name}, cluster)
	if apierrors.IsNotFound(err) {
		log.Info("Cluster of Pooler not found", "cluster", pooler.Spec.Cluster.Name)
		return ctrl.Result{}, r.markClusterNotFound(ctx, pooler)
	}
	if err != nil {
		return ctrl.Result{}, err
	}

	// Routing lags the operator's decision by one watch event (design 046
	// §4), so it is written before anything that may wait on the network.
	if err := r.patchPoolerRouting(ctx, pooler, cluster); err != nil {
		return ctrl.Result{}, fmt.Errorf("update pooler routing: %w", err)
	}

	control := r.controlClient()
	monitorSecretCreated := false
	steps := []struct {
		name string
		run  func() error
	}{
		{"RBAC", func() error { return r.ensurePoolerRBAC(ctx, pooler) }},
		{"admin Secret", func() error { return r.ensurePoolerAdminSecret(ctx, pooler) }},
		// The Deployment mounts the monitor Secret, so it exists first.
		{"monitor Secret", func() (err error) {
			monitorSecretCreated, err = r.ensurePoolerMonitorSecret(ctx, cluster)
			return err
		}},
		{"Certificates", func() error { return r.ensurePoolerCertificates(ctx, pooler, cluster) }},
		{"TLS Secret owner references", func() error { return r.ensurePoolerTLSSecretOwnership(ctx, pooler) }},
		{"Deployment", func() error { return r.ensurePoolerDeployment(ctx, pooler, cluster) }},
		{"Service", func() error { return r.ensurePoolerService(ctx, pooler) }},
		{"PodDisruptionBudget", func() error { return r.ensurePoolerPDB(ctx, pooler) }},
		{"PodMonitor", func() error { return r.ensurePoolerPodMonitor(ctx, pooler) }},
	}
	for _, step := range steps {
		if err := step.run(); err != nil {
			return ctrl.Result{}, fmt.Errorf("reconcile pooler %s: %w", step.name, err)
		}
	}

	// The monitor account only matters to ProxySQL's health checks; a primary
	// that cannot be reached now must not hold back the status.
	if err := r.reconcilePoolerMonitorAccount(ctx, control, cluster, monitorSecretCreated); err != nil {
		log.Info("Could not reconcile the pooler monitor account", "error", err.Error())
	}

	// A ready pod behind on routing catches up within seconds; poll it sooner.
	// No ready pod at all (e.g. crashlooping) waits for the Deployment watch.
	routingStale, err := r.updatePoolerStatus(ctx, control, pooler, cluster)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("update pooler status: %w", err)
	}
	if routingStale {
		return ctrl.Result{RequeueAfter: poolerPendingResyncInterval}, nil
	}
	return ctrl.Result{RequeueAfter: poolerResyncInterval}, nil
}

// controlClient returns the configured client, or a new HTTPControlClient
// when none is (SetupWithManager always sets one). It never writes the field,
// so concurrent reconciles do not race on it.
func (r *PoolerReconciler) controlClient() PoolerControlClient {
	if r.ControlClient != nil {
		return r.ControlClient
	}
	return &HTTPControlClient{Client: r.Client}
}

func (r *PoolerReconciler) clock() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
}

// forgetPooler drops the in-memory state of a deleted Pooler.
func (r *PoolerReconciler) forgetPooler(key types.NamespacedName) {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	for uid, f := range r.usersFetched {
		if f.pooler == key {
			delete(r.usersFetched, uid)
		}
	}
}

// markClusterNotFound reports a missing Cluster and drops the routing table so
// no pod keeps applying servers of a Cluster that is gone. Nothing is created
// until the Cluster exists.
func (r *PoolerReconciler) markClusterNotFound(ctx context.Context, pooler *mysqlv1alpha1.Pooler) error {
	before := pooler.DeepCopy()
	pooler.Status.Servers = nil
	meta.SetStatusCondition(&pooler.Status.Conditions, metav1.Condition{
		Type:               mysqlv1alpha1.PoolerConditionReady,
		Status:             metav1.ConditionFalse,
		Reason:             poolerReasonClusterNotFound,
		Message:            fmt.Sprintf("Cluster %q not found", pooler.Spec.Cluster.Name),
		ObservedGeneration: pooler.Generation,
	})
	return r.Status().Patch(ctx, pooler, client.MergeFrom(before))
}

// SetupWithManager sets up the controller with the Manager.
func (r *PoolerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.ControlClient == nil {
		r.ControlClient = &HTTPControlClient{Client: r.Client}
	}
	r.podMonitorAvailable = podMonitorCRDInstalled(mgr.GetRESTMapper())
	if err := mgr.GetFieldIndexer().IndexField(
		context.Background(), &mysqlv1alpha1.Pooler{}, poolerClusterIndex, poolerClusterName,
	); err != nil {
		return err
	}

	hasClusterLabel := predicate.NewPredicateFuncs(func(obj client.Object) bool {
		return obj.GetLabels()[clusterLabel] != ""
	})
	b := ctrl.NewControllerManagedBy(mgr).
		For(&mysqlv1alpha1.Pooler{}).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.Secret{}).
		Owns(&corev1.ServiceAccount{}).
		Owns(&rbacv1.Role{}).
		Owns(&rbacv1.RoleBinding{}).
		Owns(&policyv1.PodDisruptionBudget{}).
		Watches(&mysqlv1alpha1.Cluster{}, handler.EnqueueRequestsFromMapFunc(r.poolersForCluster)).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.poolersForPod),
			builder.WithPredicates(hasClusterLabel)).
		Watches(&mysqlv1alpha1.DatabaseUser{}, handler.EnqueueRequestsFromMapFunc(r.annotatePoolersForDatabaseUser))
	// Without the Prometheus Operator CRD the informer would fail to start.
	if r.podMonitorAvailable {
		b = b.Owns(&monitoringv1.PodMonitor{})
	}
	// The reconciler's in-memory throttles are guarded by stateMu, and the
	// control client is safe for concurrent use.
	return b.Named("pooler").
		WithOptions(controller.Options{MaxConcurrentReconciles: poolerMaxConcurrentReconciles}).
		Complete(r)
}
