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
	"os"
	"path/filepath"
	"strings"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/yaml"
)

// clusterScopedRBAC lists the cluster-scoped resources the namespaced Role
// omits on purpose: a Role cannot grant them (see the header of
// config/namespaced/role_namespaced.yaml).
var clusterScopedRBAC = map[string]bool{
	"/namespaces":                                    true,
	"/persistentvolumes":                             true,
	"mysql.cnmsql.co/clusterimagecatalogs":           true,
	"snapshot.storage.k8s.io/volumesnapshotclasses":  true,
	"snapshot.storage.k8s.io/volumesnapshotcontents": true,
}

// rbacGrants flattens a ClusterRole or Role manifest into group/resource/verb
// triples.
func rbacGrants(t *testing.T, path string) map[string]bool {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var role struct {
		Rules []rbacv1.PolicyRule `json:"rules"`
	}
	if err := yaml.Unmarshal(raw, &role); err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	grants := map[string]bool{}
	for _, rule := range role.Rules {
		for _, group := range rule.APIGroups {
			for _, resource := range rule.Resources {
				for _, verb := range rule.Verbs {
					grants[group+"/"+resource+" "+verb] = true
				}
			}
		}
	}
	return grants
}

// TestNamespacedRoleMatchesClusterRole keeps the hand-maintained namespaced Role
// in step with the ClusterRole generated from the RBAC markers. A namespaced
// operator missing a permission its controllers watch never syncs its cache,
// so every Cluster in that mode stalls.
func TestNamespacedRoleMatchesClusterRole(t *testing.T) {
	root := filepath.Join("..", "..")
	clusterRole := rbacGrants(t, filepath.Join(root, "config", "rbac", "role.yaml"))
	namespaced := rbacGrants(t, filepath.Join(root, "config", "namespaced", "role_namespaced.yaml"))

	for grant := range clusterRole {
		resource, _, _ := strings.Cut(grant, " ")
		if clusterScopedRBAC[resource] {
			continue
		}
		if !namespaced[grant] {
			t.Errorf("config/namespaced/role_namespaced.yaml is missing %q from config/rbac/role.yaml", grant)
		}
	}
	for grant := range namespaced {
		if !clusterRole[grant] {
			t.Errorf("config/namespaced/role_namespaced.yaml grants %q, which config/rbac/role.yaml does not", grant)
		}
	}
}
