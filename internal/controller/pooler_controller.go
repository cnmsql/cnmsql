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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
)

// poolerReasonClusterNotFound is the Ready reason of a Pooler whose Cluster
// does not exist.
const poolerReasonClusterNotFound = "ClusterNotFound"

// PoolerReconciler reconciles a Pooler object: a ProxySQL Deployment in front
// of one Cluster, with its Service, identity, certificates and admin Secret
// (design 045).
type PoolerReconciler struct {
	client.Client
	Scheme   *runtime.Scheme
	Recorder record.EventRecorder

	// OperatorImageName is the image the bootstrap-controller init container
	// copies the manager binary from.
	OperatorImageName string
	// PoolerImageName is the ProxySQL image used when spec.imageName is empty.
	PoolerImageName string

	// podMonitorAvailable records whether the Prometheus Operator PodMonitor
	// CRD is installed; detected once in SetupWithManager.
	podMonitorAvailable bool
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

// Reconcile drives a Pooler's owned resources to match its spec.
func (r *PoolerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	pooler := &mysqlv1alpha1.Pooler{}
	if err := r.Get(ctx, req.NamespacedName, pooler); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !pooler.DeletionTimestamp.IsZero() {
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

	steps := []struct {
		name string
		run  func() error
	}{
		{"RBAC", func() error { return r.ensurePoolerRBAC(ctx, pooler) }},
		{"admin Secret", func() error { return r.ensurePoolerAdminSecret(ctx, pooler) }},
		{"Certificates", func() error { return r.ensurePoolerCertificates(ctx, pooler, cluster) }},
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
	return ctrl.Result{}, nil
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
	r.podMonitorAvailable = podMonitorCRDInstalled(mgr.GetRESTMapper())
	return ctrl.NewControllerManagedBy(mgr).
		For(&mysqlv1alpha1.Pooler{}).
		Named("pooler").
		Complete(r)
}
