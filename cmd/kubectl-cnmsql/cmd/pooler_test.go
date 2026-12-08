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

package cmd

import (
	"archive/zip"
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/cmd/kubectl-cnmsql/plugin"
)

func testPooler() *mysqlv1alpha1.Pooler {
	return &mysqlv1alpha1.Pooler{
		ObjectMeta: metav1.ObjectMeta{Name: "demo-pooler", Namespace: "test"},
		Spec: mysqlv1alpha1.PoolerSpec{
			Cluster: mysqlv1alpha1.LocalObjectReference{Name: testClusterName},
		},
		Status: mysqlv1alpha1.PoolerStatus{
			Instances:      2,
			ReadyInstances: 1,
			Servers: []mysqlv1alpha1.PoolerServer{
				{Hostgroup: "writer", Instance: "demo-1", Host: "demo-1.test.svc", Port: 3306, State: "ONLINE", Weight: 1},
				{Hostgroup: "replica", Instance: "demo-2", Host: "demo-2.test.svc", Port: 3306, State: "OFFLINE_SOFT", Weight: 1},
			},
			SkippedUsers: []mysqlv1alpha1.PoolerSkippedUser{
				{Name: "legacy", Host: "10.0.0.%", Reason: "HostNotWildcard"},
			},
			Conditions: []metav1.Condition{
				{Type: "Ready", Status: metav1.ConditionFalse, Reason: "NotAllReady"},
			},
		},
	}
}

func TestPrintPoolerStatus(t *testing.T) {
	var buf strings.Builder
	origOut := plugin.Out
	plugin.Out = &stringWriter{&buf}
	t.Cleanup(func() { plugin.Out = origOut })

	env := installFakeEnv(t, testCluster(), nil)
	if err := env.Client.Create(context.Background(), testPooler()); err != nil {
		t.Fatalf("creating pooler: %v", err)
	}
	if err := runPoolerStatus(context.Background(), "demo-pooler", ""); err != nil {
		t.Fatalf("runPoolerStatus() error = %v", err)
	}
	got := buf.String()
	for _, want := range []string{
		"writer", "demo-1", "ONLINE", "OFFLINE_SOFT", "demo-pooler", testClusterName,
		"legacy", "10.0.0.%", "HostNotWildcard", "1/2", "NotAllReady",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("output missing %q:\n%s", want, got)
		}
	}
}

func TestRunPoolerStatusJSON(t *testing.T) {
	var buf strings.Builder
	origOut := plugin.Out
	plugin.Out = &stringWriter{&buf}
	t.Cleanup(func() { plugin.Out = origOut })

	env := installFakeEnv(t, testCluster(), nil)
	if err := env.Client.Create(context.Background(), testPooler()); err != nil {
		t.Fatalf("creating pooler: %v", err)
	}
	if err := runPoolerStatus(context.Background(), "demo-pooler", "json"); err != nil {
		t.Fatalf("runPoolerStatus() error = %v", err)
	}
	if !strings.Contains(buf.String(), `"hostgroup":"writer"`) {
		t.Errorf("unexpected json output: %s", buf.String())
	}
}

func TestReportIncludesPoolers(t *testing.T) {
	var buf strings.Builder
	origOut := plugin.Out
	plugin.Out = &stringWriter{&buf}
	t.Cleanup(func() { plugin.Out = origOut })

	pod := corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "demo-pooler-abc", Namespace: "test",
		Labels: map[string]string{mysqlv1alpha1.PoolerLabelName: "demo-pooler"},
	}}
	env := installFakeEnv(t, testCluster(), []corev1.Pod{pod})
	other := testPooler()
	other.Name = "other-pooler"
	other.Spec.Cluster.Name = "elsewhere"
	for _, p := range []*mysqlv1alpha1.Pooler{testPooler(), other} {
		if err := env.Client.Create(context.Background(), p); err != nil {
			t.Fatalf("creating pooler: %v", err)
		}
	}

	out := filepath.Join(t.TempDir(), "report.zip")
	if err := runReportCluster(context.Background(), testClusterName,
		plugin.ReportFormatYAML, out, clusterReportOptions{includeLogs: true},
		time.Date(2026, 8, 14, 10, 0, 0, 0, time.UTC)); err != nil {
		t.Fatalf("runReportCluster() error = %v", err)
	}
	zr, err := zip.OpenReader(out)
	if err != nil {
		t.Fatalf("opening zip: %v", err)
	}
	defer func() { _ = zr.Close() }()
	names := make([]string, 0, len(zr.File))
	var poolers string
	for _, f := range zr.File {
		names = append(names, f.Name)
		if strings.HasSuffix(f.Name, "manifests/poolers.yaml") {
			rc, err := f.Open()
			if err != nil {
				t.Fatalf("opening entry: %v", err)
			}
			b := make([]byte, 1<<16)
			n, _ := rc.Read(b)
			_ = rc.Close()
			poolers = string(b[:n])
		}
	}
	if poolers == "" {
		t.Fatalf("zip missing poolers manifest; got %v", names)
	}
	if !strings.Contains(poolers, "demo-pooler") || strings.Contains(poolers, "other-pooler") {
		t.Errorf("poolers manifest not filtered by cluster:\n%s", poolers)
	}
	if !containsEntry(names, "report_cluster_demo_20260814_100000/logs/demo-pooler-abc.log") {
		t.Errorf("zip missing pooler pod log; got %v", names)
	}
}
