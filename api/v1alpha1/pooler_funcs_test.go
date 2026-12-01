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
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func validPooler(mutate func(*Pooler)) *Pooler {
	p := &Pooler{
		ObjectMeta: metav1.ObjectMeta{Name: "p"},
		Spec:       PoolerSpec{Cluster: LocalObjectReference{Name: "c"}},
	}
	p.SetDefaults()
	if mutate != nil {
		mutate(p)
	}
	return p
}

func TestPoolerSetDefaults(t *testing.T) {
	p := &Pooler{}
	p.SetDefaults()
	if p.Spec.Instances == nil || *p.Spec.Instances != 1 {
		t.Fatalf("instances = %v, want 1", p.Spec.Instances)
	}
	if !p.ReadOnlyPortEnabled() {
		t.Fatal("read-only port should default to enabled")
	}
	if p.SplitEnabled() || p.Spec.ReadWriteSplit != nil {
		t.Fatal("split should be off and readWriteSplit nil by default")
	}

	p = &Pooler{Spec: PoolerSpec{ReadWriteSplit: &ReadWriteSplitConfiguration{Enabled: true}}}
	p.SetDefaults()
	if p.Spec.ReadWriteSplit.Consistency != PoolerConsistencyEventual {
		t.Fatalf("consistency = %q, want Eventual", p.Spec.ReadWriteSplit.Consistency)
	}
	if !p.SplitEnabled() {
		t.Fatal("split should be enabled")
	}

	off := false
	p = &Pooler{Spec: PoolerSpec{ReadOnlyPort: &off}}
	p.SetDefaults()
	if p.ReadOnlyPortEnabled() {
		t.Fatal("explicit readOnlyPort=false must be kept")
	}
}

func TestPoolerValidate(t *testing.T) {
	neg := int32(-1)
	tests := []struct {
		name      string
		mutate    func(*Pooler)
		wantField string
		wantMsg   string
	}{
		{name: "valid", mutate: nil},
		{
			name: "valid split eventual",
			mutate: func(p *Pooler) {
				p.Spec.ReadWriteSplit = &ReadWriteSplitConfiguration{Enabled: true, Consistency: PoolerConsistencyEventual}
			},
		},
		{
			name: "ReadYourWrites unsupported",
			mutate: func(p *Pooler) {
				p.Spec.ReadWriteSplit = &ReadWriteSplitConfiguration{Enabled: true, Consistency: PoolerConsistencyReadYourWrites}
			},
			wantField: "spec.readWriteSplit.consistency",
			wantMsg:   "ReadYourWrites is not yet supported",
		},
		{
			name: "split disabled explicitly",
			mutate: func(p *Pooler) {
				p.Spec.ReadWriteSplit = &ReadWriteSplitConfiguration{Enabled: false}
				p.SetDefaults()
			},
		},
		{
			name: "empty readWriteSplit",
			mutate: func(p *Pooler) {
				p.Spec.ReadWriteSplit = &ReadWriteSplitConfiguration{}
				p.SetDefaults()
			},
		},
		{
			name: "ReadYourWrites unsupported when disabled",
			mutate: func(p *Pooler) {
				p.Spec.ReadWriteSplit = &ReadWriteSplitConfiguration{Consistency: PoolerConsistencyReadYourWrites}
			},
			wantField: "spec.readWriteSplit.consistency",
			wantMsg:   "ReadYourWrites is not yet supported",
		},
		{
			name: "admin parameter",
			mutate: func(p *Pooler) {
				p.Spec.ProxySQL = &ProxySQLConfiguration{Parameters: map[string]string{"admin-foo": "1"}}
			},
			wantField: "spec.proxysql.parameters[admin-foo]",
		},
		{
			name: "non mysql parameter",
			mutate: func(p *Pooler) {
				p.Spec.ProxySQL = &ProxySQLConfiguration{Parameters: map[string]string{"foo": "1"}}
			},
			wantField: "spec.proxysql.parameters[foo]",
		},
		{
			name: "owned parameter",
			mutate: func(p *Pooler) {
				p.Spec.ProxySQL = &ProxySQLConfiguration{Parameters: map[string]string{"mysql-have_ssl": "false"}}
			},
			wantField: "spec.proxysql.parameters[mysql-have_ssl]",
		},
		{
			name: "owned monitor parameter",
			mutate: func(p *Pooler) {
				p.Spec.ProxySQL = &ProxySQLConfiguration{Parameters: map[string]string{"mysql-monitor_enabled": "false"}}
			},
			wantField: "spec.proxysql.parameters[mysql-monitor_enabled]",
		},
		{
			name: "allowed parameter",
			mutate: func(p *Pooler) {
				p.Spec.ProxySQL = &ProxySQLConfiguration{Parameters: map[string]string{"mysql-connect_timeout_server_max": "5000"}}
			},
		},
		{
			name:      "negative instances",
			mutate:    func(p *Pooler) { p.Spec.Instances = &neg },
			wantField: "spec.instances",
		},
		{
			name:      "missing cluster",
			mutate:    func(p *Pooler) { p.Spec.Cluster.Name = "" },
			wantField: "spec.cluster.name",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			errs := validPooler(tc.mutate).Validate()
			if tc.wantField == "" {
				if len(errs) != 0 {
					t.Fatalf("expected no errors, got %v", errs)
				}
				return
			}
			for _, e := range errs {
				if e.Field == tc.wantField && strings.Contains(e.Detail, tc.wantMsg) {
					return
				}
			}
			t.Fatalf("expected error on %s containing %q, got %v", tc.wantField, tc.wantMsg, errs)
		})
	}

	for _, k := range []string{
		"mysql-default_authentication_plugin", "mysql-have_ssl", "mysql-interfaces",
		"mysql-monitor_enabled", "mysql-monitor_username", "mysql-monitor_password",
		"mysql-ssl_p2s_ca", "mysql-ssl_p2s_cert", "mysql-ssl_p2s_key",
	} {
		p := validPooler(func(p *Pooler) {
			p.Spec.ProxySQL = &ProxySQLConfiguration{Parameters: map[string]string{k: "x"}}
		})
		if len(p.Validate()) == 0 {
			t.Errorf("operator-owned %s must be rejected", k)
		}
	}
}

func TestPoolerValidateUpdate(t *testing.T) {
	old := validPooler(nil)
	if errs := validPooler(nil).ValidateUpdate(old); len(errs) != 0 {
		t.Fatalf("unchanged update should pass, got %v", errs)
	}
	changed := validPooler(func(p *Pooler) { p.Spec.Cluster.Name = "other" })
	errs := changed.ValidateUpdate(old)
	found := false
	for _, e := range errs {
		if e.Field == "spec.cluster" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected spec.cluster immutable error, got %v", errs)
	}
}
