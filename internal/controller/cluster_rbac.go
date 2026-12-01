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
	"slices"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/internal/controller/topology"
)

const (
	verbGet   = "get"
	verbWatch = "watch"
)

// instanceSecretNames lists the Secrets an instance manager reads: its
// credentials and any custom monitoring queries. Object-store and replication
// Secrets are deliberately absent.
func instanceSecretNames(cluster *mysqlv1alpha1.Cluster, plan clusterPlan) []string {
	names := []string{plan.RootSecretName, plan.ControlSecretName, plan.BackupSecretName, cluster.DumpSecretName()}
	if cluster.AppSecretName() != "" {
		names = append(names, plan.AppSecretName)
	}
	if m := cluster.Spec.Monitoring; m != nil {
		for _, ref := range m.CustomQueriesSecret {
			names = append(names, ref.Name)
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// instanceConfigMapNames lists the custom monitoring query ConfigMaps an
// instance manager reads.
func instanceConfigMapNames(cluster *mysqlv1alpha1.Cluster) []string {
	var names []string
	if m := cluster.Spec.Monitoring; m != nil {
		for _, ref := range m.CustomQueriesConfigMap {
			names = append(names, ref.Name)
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// ensureInstanceRBAC provisions the per-Cluster Role and the per-instance
// ServiceAccounts that let each instance's in-Pod reconciler watch this Cluster
// and patch only the status fields it owns. Each Pod runs under its own
// ServiceAccount (<instance-name>-instance) so the admission webhook can
// identify the caller and authorise it by name. All resources are owned by the
// Cluster for garbage collection.
func (r *ClusterReconciler) ensureInstanceRBAC(ctx context.Context, cluster *mysqlv1alpha1.Cluster, plan clusterPlan) error {
	name := cluster.Name + "-instance"
	topologyReconciler := r.topologyReconciler(cluster)

	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cluster.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, role, func() error {
		role.Labels = labelsFor(cluster, "", "")
		role.Rules = []rbacv1.PolicyRule{
			{
				APIGroups:     []string{mysqlv1alpha1.GroupVersion.Group},
				Resources:     []string{"clusters"},
				Verbs:         []string{verbGet, "list", verbWatch},
				ResourceNames: []string{cluster.Name},
			},
			{
				// The instance manager reads its account passwords through the API
				// (design 030). Named Secrets only, and never list: list would
				// expose every Secret in the namespace.
				APIGroups:     []string{""},
				Resources:     []string{"secrets"},
				Verbs:         []string{verbGet, verbWatch},
				ResourceNames: instanceSecretNames(cluster, plan),
			},
		}
		// An empty resourceNames would grant every ConfigMap, so the rule only
		// exists while the Cluster references some.
		if names := instanceConfigMapNames(cluster); len(names) > 0 {
			role.Rules = append(role.Rules, rbacv1.PolicyRule{
				APIGroups:     []string{""},
				Resources:     []string{"configmaps"},
				Verbs:         []string{verbGet},
				ResourceNames: names,
			})
		}
		role.Rules = append(role.Rules, topologyReconciler.InstancePolicyRules(cluster)...)
		return controllerutil.SetControllerReference(cluster, role, r.Scheme)
	}); err != nil {
		return err
	}

	// A primary or promotion target above the desired count keeps its Pod until
	// the role moves back in range, so it keeps its identity too: deleting its
	// ServiceAccount would invalidate the Pod's token, and it could then neither
	// take the primary lease nor report its promotion.
	instances := append(plan.instanceNames(cluster), outOfRangePrimaries(cluster, plan)...)
	desired := make(map[string]string, len(instances)) // SA name -> instance name
	for _, inst := range instances {
		saName := inst + "-instance"
		desired[saName] = inst
		sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: saName, Namespace: cluster.Namespace}}
		if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, sa, func() error {
			sa.Labels = labelsFor(cluster, inst, "")
			return controllerutil.SetControllerReference(cluster, sa, r.Scheme)
		}); err != nil {
			return err
		}
		if err := topologyReconciler.ReconcileInstanceRBAC(ctx, cluster, topology.InstanceIdentity{
			InstanceName:       inst,
			ServiceAccountName: saName,
			Labels:             labelsFor(cluster, inst, ""),
		}); err != nil {
			return err
		}
	}

	binding := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: cluster.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, binding, func() error {
		binding.Labels = labelsFor(cluster, "", "")
		binding.RoleRef = rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "Role",
			Name:     name,
		}
		subjects := make([]rbacv1.Subject, 0, len(desired))
		for saName := range desired {
			subjects = append(subjects, rbacv1.Subject{
				Kind:      rbacv1.ServiceAccountKind,
				Name:      saName,
				Namespace: cluster.Namespace,
			})
		}
		sort.Slice(subjects, func(i, j int) bool { return subjects[i].Name < subjects[j].Name })
		binding.Subjects = subjects
		return controllerutil.SetControllerReference(cluster, binding, r.Scheme)
	}); err != nil {
		return err
	}

	// Remove ServiceAccounts for instances that are no longer desired (scale-down)
	// so their identities cannot be reused to patch status later.
	saList := &corev1.ServiceAccountList{}
	if err := r.List(ctx, saList, client.InNamespace(cluster.Namespace),
		client.MatchingLabels{clusterLabel: cluster.Name}); err != nil {
		return err
	}
	for i := range saList.Items {
		sa := &saList.Items[i]
		if _, ok := desired[sa.Name]; ok {
			continue
		}
		if strings.HasSuffix(sa.Name, "-instance") && strings.HasPrefix(sa.Name, cluster.Name+"-") {
			if err := r.Delete(ctx, sa); err != nil && !apierrors.IsNotFound(err) {
				return err
			}
		}
	}

	return nil
}
