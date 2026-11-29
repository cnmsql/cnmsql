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
	"io"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientsetfake "k8s.io/client-go/kubernetes/fake"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/cmd/kubectl-cnmsql/plugin"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/webserver"
)

func parseTime(t *testing.T, s string) time.Time {
	t.Helper()
	ts, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatalf("parse time %q: %v", s, err)
	}
	return ts
}

func TestRedactSecretBlanksValuesKeepsKeys(t *testing.T) {
	t.Parallel()
	secret := corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "demo-ca"},
		Data:       map[string][]byte{"ca.crt": []byte("SECRET"), "tls.key": []byte("KEY")},
	}
	r := plugin.RedactSecret(secret)
	if r.Data["ca.crt"] == nil || len(r.Data["ca.crt"]) != 0 {
		t.Errorf("ca.crt not blanked: %q", r.Data["ca.crt"])
	}
	if r.Data["tls.key"] == nil || len(r.Data["tls.key"]) != 0 {
		t.Errorf("tls.key not blanked: %q", r.Data["tls.key"])
	}
	if _, ok := r.Data["ca.crt"]; !ok {
		t.Error("ca.crt key removed")
	}
}

func TestRedactConfigMapBlanksValues(t *testing.T) {
	t.Parallel()
	cm := corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "demo-cm"},
		Data:       map[string]string{"config": "sensitive"},
	}
	r := plugin.RedactConfigMap(cm)
	if r.Data["config"] != "" {
		t.Errorf("config not blanked: %q", r.Data["config"])
	}
	if _, ok := r.Data["config"]; !ok {
		t.Error("config key removed")
	}
}

func TestRedactSecretDropsLastAppliedAndManagedFields(t *testing.T) {
	t.Parallel()
	annotations := map[string]string{
		corev1.LastAppliedConfigAnnotation: `{"data":{"password":"U0VDUkVU"}}`,
		"team":                             "db",
	}
	secret := corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:          "demo-app",
			Annotations:   annotations,
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubectl"}},
		},
		Data: map[string][]byte{"password": []byte("SECRET")},
	}
	r := plugin.RedactSecret(secret)
	if _, ok := r.Annotations[corev1.LastAppliedConfigAnnotation]; ok {
		t.Error("last-applied-configuration annotation kept")
	}
	if r.Annotations["team"] != "db" {
		t.Errorf("unrelated annotation lost: %v", r.Annotations)
	}
	if r.ManagedFields != nil {
		t.Errorf("managedFields kept: %v", r.ManagedFields)
	}
	if _, ok := annotations[corev1.LastAppliedConfigAnnotation]; !ok {
		t.Error("input annotations mutated")
	}
}

func TestRedactConfigMapBlanksBinaryDataAndDropsLastApplied(t *testing.T) {
	t.Parallel()
	cm := corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: "demo-cm",
			Annotations: map[string]string{
				corev1.LastAppliedConfigAnnotation: `{"binaryData":{"blob":"U0VDUkVU"}}`,
			},
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubectl"}},
		},
		BinaryData: map[string][]byte{"blob": []byte("SECRET")},
	}
	r := plugin.RedactConfigMap(cm)
	if v, ok := r.BinaryData["blob"]; !ok || len(v) != 0 {
		t.Errorf("blob not blanked or key removed: %q (present=%v)", v, ok)
	}
	if _, ok := r.Annotations[corev1.LastAppliedConfigAnnotation]; ok {
		t.Error("last-applied-configuration annotation kept")
	}
	if r.ManagedFields != nil {
		t.Errorf("managedFields kept: %v", r.ManagedFields)
	}
	if string(cm.BinaryData["blob"]) != "SECRET" {
		t.Error("input binaryData mutated")
	}
}

func TestRedactWebhookClientConfigBlanksCA(t *testing.T) {
	t.Parallel()
	cfg := admissionregistrationv1.WebhookClientConfig{CABundle: []byte("REALCA")}
	r := plugin.RedactWebhookClientConfig(cfg)
	if string(r.CABundle) != "-" {
		t.Errorf("CABundle = %q, want %q", r.CABundle, "-")
	}
	empty := admissionregistrationv1.WebhookClientConfig{}
	if got := plugin.RedactWebhookClientConfig(empty); len(got.CABundle) != 0 {
		t.Error("empty CABundle should remain empty")
	}
}

func TestReportNameIsTimestamped(t *testing.T) {
	t.Parallel()
	got := plugin.ReportName("cluster", parseTime(t, "2026-08-14T10:00:00Z"), "demo")
	want := "report_cluster_demo_20260814_100000"
	if got != want {
		t.Errorf("ReportName() = %q, want %q", got, want)
	}
}

func TestRunReportClusterProducesNonEmptyZip(t *testing.T) {
	var buf strings.Builder
	origOut := plugin.Out
	plugin.Out = &stringWriter{&buf}
	t.Cleanup(func() { plugin.Out = origOut })

	cluster := testCluster()
	cluster.Status.Phase = phaseReady
	pods := []corev1.Pod{
		testPod(firstInstance),
		testPod("demo-2"),
	}
	env := installFakeEnv(t, cluster, pods)
	// Add a Backup for the cluster via the controller-runtime fake client.
	if err := env.Client.Create(context.Background(), &mysqlv1alpha1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: "b1", Namespace: "test"},
		Spec:       mysqlv1alpha1.BackupSpec{Cluster: mysqlv1alpha1.LocalObjectReference{Name: testClusterName}},
	}); err != nil {
		t.Fatalf("creating backup: %v", err)
	}
	origDialer := statusDialer
	statusDialer = fakeStatusDialer(t, firstInstance, &webserver.Status{
		InstanceName: firstInstance, Role: webserver.RolePrimary, GTIDExecuted: "uuid:1-42",
	})
	t.Cleanup(func() { statusDialer = origDialer })

	dir := t.TempDir()
	out := filepath.Join(dir, "report.zip")
	if err := runReportCluster(context.Background(), testClusterName,
		plugin.ReportFormatYAML, out, clusterReportOptions{}, parseTime(t, "2026-08-14T10:00:00Z")); err != nil {
		t.Fatalf("runReportCluster() error = %v", err)
	}

	zr, err := zip.OpenReader(out)
	if err != nil {
		t.Fatalf("opening zip: %v", err)
	}
	names := make([]string, 0, len(zr.File))
	for _, f := range zr.File {
		names = append(names, f.Name)
	}
	if len(names) == 0 {
		t.Fatalf("zip is empty")
	}
	wantEntries := []string{
		"report_cluster_demo_20260814_100000/manifests/cluster.yaml",
		"report_cluster_demo_20260814_100000/manifests/cluster-pods.yaml",
		"report_cluster_demo_20260814_100000/manifests/backups.yaml",
		"report_cluster_demo_20260814_100000/manifests/events.yaml",
		"report_cluster_demo_20260814_100000/status/demo-1.yaml",
		"report_cluster_demo_20260814_100000/status/demo-2.yaml",
	}
	for _, want := range wantEntries {
		if !containsEntry(names, want) {
			t.Errorf("zip missing %q; got %v", want, names)
		}
	}
	reachable := readZipEntry(t, &zr.Reader, "report_cluster_demo_20260814_100000/status/demo-1.yaml")
	if !strings.Contains(reachable, "uuid:1-42") || strings.Contains(reachable, "error:") {
		t.Errorf("reachable instance status not recorded:\n%s", reachable)
	}
	unreachable := readZipEntry(t, &zr.Reader, "report_cluster_demo_20260814_100000/status/demo-2.yaml")
	if !strings.Contains(unreachable, "demo-2 unreachable") {
		t.Errorf("unreachable instance error not recorded:\n%s", unreachable)
	}
	if buf.Len() == 0 || !strings.Contains(buf.String(), "Successfully written report") {
		t.Errorf("expected success message, got %q", buf.String())
	}
	if err := zr.Close(); err != nil {
		t.Fatalf("closing zip: %v", err)
	}
}

func TestRunReportOperatorRedactsByDefault(t *testing.T) {
	var buf strings.Builder
	origOut := plugin.Out
	plugin.Out = &stringWriter{&buf}
	t.Cleanup(func() { plugin.Out = origOut })

	cluster := testCluster()
	env := installFakeEnv(t, cluster, nil)
	// Build a fake clientset carrying the operator deployment + a secret, so
	// the operator report can collect them. The controller-runtime fake client
	// (env.Client) already has the cluster; the typed clientset (env.Clientset)
	// is empty, so replace it with one carrying the operator resources.
	operatorDeployment := makeOperatorDeployment()
	operatorDeployment.Namespace = "test"
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "op-secret", Namespace: "test"},
		Data:       map[string][]byte{"token": []byte("supersecret")},
	}
	env.Clientset = clientsetfake.NewClientset(operatorDeployment, secret)

	dir := t.TempDir()
	out := filepath.Join(dir, "op-report.zip")
	if err := runReportOperator(context.Background(), plugin.ReportFormatYAML,
		out, false, false, false, parseTime(t, "2026-08-14T10:00:00Z")); err != nil {
		t.Fatalf("runReportOperator() error = %v", err)
	}

	zr, err := zip.OpenReader(out)
	if err != nil {
		t.Fatalf("opening zip: %v", err)
	}
	var secretContent string
	for _, f := range zr.File {
		if !strings.Contains(f.Name, "op-secret(secret)") {
			continue
		}
		rc, err := f.Open()
		if err != nil {
			t.Fatalf("opening entry: %v", err)
		}
		b := make([]byte, 4096)
		n, _ := rc.Read(b)
		_ = rc.Close()
		secretContent = string(b[:n])
	}
	if err := zr.Close(); err != nil {
		t.Fatalf("closing zip: %v", err)
	}
	if secretContent == "" {
		t.Fatal("redacted secret entry not found in zip")
	}
	if strings.Contains(secretContent, "supersecret") {
		t.Errorf("secret value not redacted:\n%s", secretContent)
	}
	if !strings.Contains(secretContent, "token") {
		t.Errorf("secret key lost after redaction:\n%s", secretContent)
	}
}

func TestRunReportOperatorCollectsCnmsqlCRDs(t *testing.T) {
	var buf strings.Builder
	origOut := plugin.Out
	plugin.Out = &stringWriter{&buf}
	t.Cleanup(func() { plugin.Out = origOut })

	env := installFakeEnv(t, testCluster(), nil)
	ours := &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "clusters." + mysqlv1alpha1.SchemeGroupVersion.Group},
		Spec:       apiextensionsv1.CustomResourceDefinitionSpec{Group: mysqlv1alpha1.SchemeGroupVersion.Group},
		Status:     apiextensionsv1.CustomResourceDefinitionStatus{StoredVersions: []string{"v1alpha1"}},
	}
	foreign := &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "certificates.cert-manager.io"},
		Spec:       apiextensionsv1.CustomResourceDefinitionSpec{Group: "cert-manager.io"},
	}
	for _, crd := range []*apiextensionsv1.CustomResourceDefinition{ours, foreign} {
		if err := env.Client.Create(context.Background(), crd); err != nil {
			t.Fatalf("creating CRD %q: %v", crd.Name, err)
		}
	}
	operatorDeployment := makeOperatorDeployment()
	operatorDeployment.Namespace = "test"
	env.Clientset = clientsetfake.NewClientset(operatorDeployment)

	out := filepath.Join(t.TempDir(), "op-report.zip")
	if err := runReportOperator(context.Background(), plugin.ReportFormatYAML,
		out, false, false, false, parseTime(t, "2026-08-15T09:30:00Z")); err != nil {
		t.Fatalf("runReportOperator() error = %v", err)
	}
	zr, err := zip.OpenReader(out)
	if err != nil {
		t.Fatalf("opening zip: %v", err)
	}
	t.Cleanup(func() { _ = zr.Close() })
	crds := readZipEntry(t, &zr.Reader, "report_operator_20260815_093000/manifests/crds.yaml")
	if !strings.Contains(crds, ours.Name) {
		t.Errorf("cnmsql CRD missing from report:\n%s", crds)
	}
	if strings.Contains(crds, foreign.Name) {
		t.Errorf("foreign CRD included in report:\n%s", crds)
	}
}

func readZipEntry(t *testing.T, zr *zip.Reader, name string) string {
	t.Helper()
	for _, f := range zr.File {
		if f.Name != name {
			continue
		}
		rc, err := f.Open()
		if err != nil {
			t.Fatalf("opening %q: %v", name, err)
		}
		defer func() { _ = rc.Close() }()
		b, err := io.ReadAll(rc)
		if err != nil {
			t.Fatalf("reading %q: %v", name, err)
		}
		return string(b)
	}
	t.Fatalf("zip entry %q not found", name)
	return ""
}

func operatorDeploymentIn(namespace string) *appsv1.Deployment {
	d := makeOperatorDeployment()
	d.Namespace = namespace
	return d
}

func TestGetOperatorDeploymentDiscovery(t *testing.T) {
	cases := []struct {
		name      string
		namespace string
		flagSet   bool
		installed []string
		pick      string
		want      string
		wantErr   string
	}{
		{name: "current namespace wins", namespace: "app", installed: []string{"app", "cnmsql-system"}, want: "app"},
		{name: "falls back to the sole operator", namespace: "default",
			installed: []string{"cnmsql-system"}, want: "cnmsql-system"},
		{name: "asks when several are installed", namespace: "default",
			installed: []string{"team-b", "team-a"}, pick: "team-b", want: "team-b"},
		{name: "explicit -n does not search elsewhere", namespace: "app", flagSet: true,
			installed: []string{"cnmsql-system"}, wantErr: `in namespace "app"`},
		{name: "none installed", namespace: "default", wantErr: "in any namespace"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			objects := make([]runtime.Object, 0, len(tc.installed))
			for _, ns := range tc.installed {
				objects = append(objects, operatorDeploymentIn(ns))
			}
			env := &plugin.Env{Namespace: tc.namespace, Clientset: clientsetfake.NewClientset(objects...)}

			origFlag, origSelect := namespaceFlagSet, selectOperator
			t.Cleanup(func() { namespaceFlagSet, selectOperator = origFlag, origSelect })
			namespaceFlagSet = func() bool { return tc.flagSet }
			var offered []string
			selectOperator = func(candidates []appsv1.Deployment) (appsv1.Deployment, error) {
				for i := range candidates {
					offered = append(offered, candidates[i].Namespace)
				}
				for i := range candidates {
					if candidates[i].Namespace == tc.pick {
						return candidates[i], nil
					}
				}
				t.Fatalf("selector offered %v, test picks %q", offered, tc.pick)
				return appsv1.Deployment{}, nil
			}

			got, err := getOperatorDeployment(context.Background(), env)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("error = %v, want it to contain %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("getOperatorDeployment() error = %v", err)
			}
			if got.Namespace != tc.want {
				t.Errorf("picked namespace %q, want %q", got.Namespace, tc.want)
			}
			if tc.pick != "" && !slices.Equal(offered, []string{"team-a", "team-b"}) {
				t.Errorf("selector offered %v, want namespaces sorted", offered)
			}
		})
	}
}

func TestMultipleOperatorsErrorNamesNamespaces(t *testing.T) {
	t.Parallel()
	err := multipleOperatorsError([]appsv1.Deployment{*operatorDeploymentIn("a"), *operatorDeploymentIn("b")})
	if got := err.Error(); !strings.Contains(got, "a, b") || !strings.Contains(got, "-n") {
		t.Errorf("error = %q, want it to list the namespaces and mention -n", got)
	}
}

// stringWriter is a minimal io.Writer over a strings.Builder.
type stringWriter struct{ b *strings.Builder }

func (w *stringWriter) Write(p []byte) (int, error) { return w.b.Write(p) }

func containsEntry(names []string, want string) bool {
	return slices.Contains(names, want)
}

func makeOperatorDeployment() *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name: "controller-manager", Namespace: "cnmsql-system",
			Labels: map[string]string{operatorNameLabel: operatorNameValue},
		},
	}
}
