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

package v1alpha1

import (
	"strings"

	"k8s.io/apimachinery/pkg/util/validation/field"
)

// PoolerLabelName is the label the operator stamps on every resource owned by
// a Pooler, carrying the Pooler's name as its value. It selects the ProxySQL
// pods of a Pooler.
const PoolerLabelName = "mysql.cnmsql.co/pooler"

// poolerOwnedParameters are the ProxySQL variables the operator sets itself
// and users may not override.
var poolerOwnedParameters = map[string]bool{
	"mysql-default_authentication_plugin": true,
	"mysql-have_ssl":                      true,
	"mysql-interfaces":                    true,
	"mysql-monitor_enabled":               true,
	"mysql-monitor_username":              true,
	"mysql-monitor_password":              true,
	// The pooler's client certificate to mysqld: replacing it would bypass
	// the Cluster's client CA wiring.
	"mysql-ssl_p2s_ca":   true,
	"mysql-ssl_p2s_cert": true,
	"mysql-ssl_p2s_key":  true,
}

// IsPoolerOwnedParameter reports whether a ProxySQL variable is set by the
// operator and so may not be overridden through spec.parameters.
func IsPoolerOwnedParameter(key string) bool { return poolerOwnedParameters[key] }

// SetDefaults fills the defaults the CRD schema would apply, so objects built
// in code behave the same as ones read from the API server.
func (p *Pooler) SetDefaults() {
	if p.Spec.Instances == nil {
		one := int32(1)
		p.Spec.Instances = &one
	}
	if p.Spec.ReadOnlyPort == nil {
		t := true
		p.Spec.ReadOnlyPort = &t
	}
	if p.Spec.ReadWriteSplit != nil && p.Spec.ReadWriteSplit.Consistency == "" {
		p.Spec.ReadWriteSplit.Consistency = PoolerConsistencyEventual
	}
}

// ReadOnlyPortEnabled reports whether the read-only listener is exposed.
func (p *Pooler) ReadOnlyPortEnabled() bool {
	return p.Spec.ReadOnlyPort == nil || *p.Spec.ReadOnlyPort
}

// SplitEnabled reports whether read/write splitting is on for the main port.
func (p *Pooler) SplitEnabled() bool {
	return p.Spec.ReadWriteSplit != nil && p.Spec.ReadWriteSplit.Enabled
}

// Validate checks the Pooler spec.
func (p *Pooler) Validate() field.ErrorList {
	var errs field.ErrorList
	specPath := field.NewPath("spec")

	if p.Spec.Cluster.Name == "" {
		errs = append(errs, field.Required(specPath.Child("cluster", "name"), "cluster name is required"))
	}
	if p.Spec.Instances != nil && *p.Spec.Instances < 0 {
		errs = append(errs, field.Invalid(specPath.Child("instances"), *p.Spec.Instances, "must be >= 0"))
	}

	if rw := p.Spec.ReadWriteSplit; rw != nil {
		cPath := specPath.Child("readWriteSplit", "consistency")
		if rw.Consistency == PoolerConsistencyReadYourWrites {
			errs = append(errs, field.Invalid(cPath, rw.Consistency, "ReadYourWrites is not yet supported"))
		}
	}

	if p.Spec.ProxySQL != nil {
		paramsPath := specPath.Child("proxysql", "parameters")
		for key := range p.Spec.ProxySQL.Parameters {
			keyPath := paramsPath.Key(key)
			switch {
			case strings.HasPrefix(key, "admin-"):
				errs = append(errs, field.Forbidden(keyPath, "admin-* variables cannot be set"))
			case !strings.HasPrefix(key, "mysql-"):
				errs = append(errs, field.Invalid(keyPath, key, "only mysql-* variables can be set"))
			case poolerOwnedParameters[key]:
				errs = append(errs, field.Forbidden(keyPath, "variable is managed by the operator"))
			}
		}
	}
	return errs
}

// ValidateUpdate checks the changes between two versions of a Pooler.
func (p *Pooler) ValidateUpdate(old *Pooler) field.ErrorList {
	errs := p.Validate()
	if p.Spec.Cluster != old.Spec.Cluster {
		errs = append(errs, field.Invalid(field.NewPath("spec", "cluster"), p.Spec.Cluster, "spec.cluster is immutable"))
	}
	return errs
}
