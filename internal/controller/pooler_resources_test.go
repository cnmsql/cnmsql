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
	"testing"

	monitoringv1 "github.com/prometheus-operator/prometheus-operator/pkg/apis/monitoring/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/webserver"
)

const (
	testPoolerName    = "pooler-rw"
	testOperatorImage = "ghcr.io/cnmsql/cnmsql:test"
)

func basePooler() *mysqlv1alpha1.Pooler {
	pooler := &mysqlv1alpha1.Pooler{
		ObjectMeta: metav1.ObjectMeta{Name: testPoolerName, Namespace: "default", UID: "pooler-uid"},
		Spec: mysqlv1alpha1.PoolerSpec{
			Cluster: mysqlv1alpha1.LocalObjectReference{Name: scheduledTestCluster},
		},
	}
	pooler.SetDefaults()
	return pooler
}

func poolerReconciler(t *testing.T, objs ...client.Object) *PoolerReconciler {
	t.Helper()
	scheme := testScheme(t)
	return &PoolerReconciler{
		Client: fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(objs...).
			WithStatusSubresource(&mysqlv1alpha1.Pooler{}).
			WithIndex(&mysqlv1alpha1.Pooler{}, poolerClusterIndex, poolerClusterName).
			Build(),
		Scheme:            scheme,
		Recorder:          record.NewFakeRecorder(10),
		OperatorImageName: testOperatorImage,
		PoolerImageName:   defaultPoolerImage,
		ControlClient:     &fakePoolerControl{},
	}
}

func reconcilePooler(t *testing.T, r *PoolerReconciler, pooler *mysqlv1alpha1.Pooler) {
	t.Helper()
	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Namespace: pooler.Namespace, Name: pooler.Name},
	})
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
}

func containerPorts(c corev1.Container) []int32 {
	ports := make([]int32, 0, len(c.Ports))
	for _, p := range c.Ports {
		ports = append(ports, p.ContainerPort)
	}
	return ports
}

func findContainer(containers []corev1.Container, name string) *corev1.Container {
	for i := range containers {
		if containers[i].Name == name {
			return &containers[i]
		}
	}
	return nil
}

func volumeSecretName(spec corev1.PodSpec, mountPath string) string {
	main := findContainer(spec.Containers, poolerContainerName)
	if main == nil {
		return ""
	}
	for _, m := range main.VolumeMounts {
		if m.MountPath != mountPath {
			continue
		}
		for _, v := range spec.Volumes {
			if v.Name == m.Name && v.Secret != nil {
				return v.Secret.SecretName
			}
		}
	}
	return ""
}

func TestPoolerDeploymentShape(t *testing.T) {
	t.Parallel()
	r := poolerReconciler(t)
	cluster := baseCluster()
	pooler := basePooler()

	deploy := r.buildDeployment(pooler, cluster)
	spec := deploy.Spec.Template.Spec

	init := findContainer(spec.InitContainers, bootstrapControllerName)
	if init == nil {
		t.Fatalf("init container %q missing", bootstrapControllerName)
	}
	if init.Image != testOperatorImage {
		t.Errorf("init image = %q, want %q", init.Image, testOperatorImage)
	}
	if !slices.Equal(init.Args, []string{"bootstrap", "/controller/manager"}) {
		t.Errorf("init args = %v", init.Args)
	}
	main := findContainer(spec.Containers, poolerContainerName)
	if main == nil {
		t.Fatalf("container %q missing", poolerContainerName)
	}
	if !slices.Equal(main.Command, []string{"/controller/manager", "pooler", "run"}) {
		t.Errorf("command = %v", main.Command)
	}
	if main.Image != defaultPoolerImage {
		t.Errorf("image = %q, want %q", main.Image, defaultPoolerImage)
	}
	ports := containerPorts(*main)
	if !slices.Contains(ports, 6033) || !slices.Contains(ports, 6034) {
		t.Errorf("ports = %v, want 6033 and 6034", ports)
	}
	if !slices.Contains(ports, poolerMetricsPort) || !slices.Contains(ports, poolerHealthPort) {
		t.Errorf("ports = %v, want metrics and health", ports)
	}
	if s := deploy.Spec.Strategy; s.Type != appsv1.RollingUpdateDeploymentStrategyType ||
		s.RollingUpdate == nil || s.RollingUpdate.MaxUnavailable.IntValue() != 0 || s.RollingUpdate.MaxSurge.IntValue() != 1 {
		t.Errorf("strategy = %+v", s)
	}
	if deploy.Spec.Selector.MatchLabels[poolerLabel] != pooler.Name ||
		deploy.Spec.Template.Labels[poolerLabel] != pooler.Name {
		t.Errorf("selector/labels = %v / %v", deploy.Spec.Selector.MatchLabels, deploy.Spec.Template.Labels)
	}

	off := false
	pooler.Spec.ReadOnlyPort = &off
	pooler.Spec.ImageName = "example.com/proxysql:3.0.99"
	deploy = r.buildDeployment(pooler, cluster)
	main = findContainer(deploy.Spec.Template.Spec.Containers, poolerContainerName)
	if slices.Contains(containerPorts(*main), 6034) {
		t.Errorf("readOnlyPort false: ports = %v, want no 6034", containerPorts(*main))
	}
	if main.Image != "example.com/proxysql:3.0.99" {
		t.Errorf("image override = %q", main.Image)
	}
}

func TestPoolerPodRuntime(t *testing.T) {
	t.Parallel()
	r := poolerReconciler(t)
	cluster := baseCluster()
	pooler := basePooler()
	spec := r.buildDeployment(pooler, cluster).Spec.Template.Spec
	main := findContainer(spec.Containers, poolerContainerName)
	if main == nil {
		t.Fatalf("container %q missing", poolerContainerName)
	}
	for _, env := range []string{"POOLER_NAME", "POOLER_NAMESPACE", "CLUSTER_NAME", "POD_NAME"} {
		if !slices.ContainsFunc(main.Env, func(e corev1.EnvVar) bool { return e.Name == env }) {
			t.Errorf("env %s missing", env)
		}
	}
	if main.ReadinessProbe == nil || main.ReadinessProbe.HTTPGet.Path != "/readyz" ||
		main.ReadinessProbe.HTTPGet.Port.IntValue() != poolerHealthPort {
		t.Errorf("readiness probe = %+v", main.ReadinessProbe)
	}
	if main.LivenessProbe == nil || main.LivenessProbe.HTTPGet.Path != "/healthz" {
		t.Errorf("liveness probe = %+v", main.LivenessProbe)
	}
	if main.Lifecycle == nil || main.Lifecycle.PreStop == nil ||
		!slices.Equal(main.Lifecycle.PreStop.Exec.Command, []string{"/controller/manager", "pooler", "prestop"}) {
		t.Errorf("preStop = %+v", main.Lifecycle)
	}
	if spec.TerminationGracePeriodSeconds == nil || *spec.TerminationGracePeriodSeconds != 60 {
		t.Errorf("grace period = %v", spec.TerminationGracePeriodSeconds)
	}
	if sc := spec.SecurityContext; sc == nil || sc.RunAsUser == nil || *sc.RunAsUser != 999 ||
		sc.FSGroup == nil || *sc.FSGroup != 999 || sc.RunAsNonRoot == nil || !*sc.RunAsNonRoot {
		t.Errorf("pod security context = %+v", spec.SecurityContext)
	}
	if spec.ServiceAccountName != pooler.Name {
		t.Errorf("service account = %q", spec.ServiceAccountName)
	}
	mounts := map[string]string{
		"/etc/cnmsql/pooler/admin":      pooler.Name + "-admin",
		"/etc/cnmsql/pooler/client-tls": pooler.Name + "-client",
		"/etc/cnmsql/pooler/server-tls": pooler.Name + "-server",
		"/etc/cnmsql/pooler/ca":         cluster.Name + "-ca",
		"/etc/cnmsql/pooler/monitor":    cluster.Name + "-pooler-monitor",
	}
	for path, secret := range mounts {
		if got := volumeSecretName(spec, path); got != secret {
			t.Errorf("secret mounted at %s = %q, want %q", path, got, secret)
		}
	}
	for _, path := range []string{"/controller", "/var/lib/proxysql"} {
		if !slices.ContainsFunc(main.VolumeMounts, func(m corev1.VolumeMount) bool { return m.MountPath == path }) {
			t.Errorf("mount %s missing", path)
		}
	}
}

func TestPoolerDeploymentCAOverrideAndTemplate(t *testing.T) {
	t.Parallel()
	r := poolerReconciler(t)
	cluster := baseCluster()
	cluster.Spec.Certificates = &mysqlv1alpha1.CertificatesConfiguration{ServerCASecret: "my-ca"}
	pooler := basePooler()
	pooler.Spec.Template = &mysqlv1alpha1.PoolerPodTemplateSpec{
		ObjectMeta: mysqlv1alpha1.Metadata{Labels: map[string]string{
			"team":                   "db",
			poolerLabel:              "hijack",
			clusterLabel:             "x",
			podMonitorClusterLabel:   "x",
			"cnmsql.cnmsql.co/other": "x",
			appLabelKey:              "evil",
		}},
		Resources:    corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}},
		NodeSelector: map[string]string{"pool": "proxies"},
		Tolerations:  []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpExists}},
		Affinity:     &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{}},
	}

	deploy := r.buildDeployment(pooler, cluster)
	spec := deploy.Spec.Template.Spec
	if got := volumeSecretName(spec, "/etc/cnmsql/pooler/ca"); got != "my-ca" {
		t.Errorf("CA secret = %q, want my-ca", got)
	}
	for _, v := range spec.Volumes {
		if v.Secret != nil && v.Secret.SecretName == "my-ca" &&
			(len(v.Secret.Items) != 1 || v.Secret.Items[0].Key != caCertKey) {
			t.Errorf("CA volume must project only ca.crt, got %+v", v.Secret.Items)
		}
	}
	main := findContainer(spec.Containers, poolerContainerName)
	if main.Resources.Limits.Cpu().String() != "1" {
		t.Errorf("resources = %+v", main.Resources)
	}
	if spec.NodeSelector["pool"] != "proxies" || len(spec.Tolerations) != 1 || spec.Affinity == nil {
		t.Errorf("scheduling not applied: %+v %+v %+v", spec.NodeSelector, spec.Tolerations, spec.Affinity)
	}
	labels := deploy.Spec.Template.Labels
	if labels["team"] != "db" || labels[poolerLabel] != pooler.Name || labels[appLabelKey] != appLabelValue {
		t.Errorf("template labels = %v", labels)
	}
	for _, reserved := range []string{clusterLabel, podMonitorClusterLabel, "cnmsql.cnmsql.co/other"} {
		if _, ok := labels[reserved]; ok {
			t.Errorf("reserved template label %s reached the pod template: %v", reserved, labels)
		}
	}
}

func TestPoolerServicePorts(t *testing.T) {
	t.Parallel()
	r := poolerReconciler(t)
	pooler := basePooler()

	svc := r.buildService(pooler)
	got := map[int32]int{}
	for _, p := range svc.Spec.Ports {
		got[p.Port] = p.TargetPort.IntValue()
		if p.Port == 6032 || p.TargetPort.IntValue() == 6032 {
			t.Errorf("admin port exposed: %+v", p)
		}
	}
	if got[3306] != 6033 || got[3307] != 6034 || len(got) != 2 {
		t.Errorf("ports = %v, want 3306->6033 and 3307->6034", got)
	}
	if svc.Spec.Selector[poolerLabel] != pooler.Name {
		t.Errorf("selector = %v", svc.Spec.Selector)
	}

	off := false
	pooler.Spec.ReadOnlyPort = &off
	svc = r.buildService(pooler)
	if len(svc.Spec.Ports) != 1 || svc.Spec.Ports[0].Port != 3306 || svc.Spec.Ports[0].TargetPort.IntValue() != 6033 {
		t.Errorf("readOnlyPort false: ports = %+v", svc.Spec.Ports)
	}
}

func getCertificate(t *testing.T, c client.Client, name string) (*unstructured.Unstructured, error) {
	t.Helper()
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(certificateGVK)
	err := c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: name}, obj)
	return obj, err
}

func assertOwnedByPooler(t *testing.T, kind string, obj metav1.Object, pooler *mysqlv1alpha1.Pooler) {
	t.Helper()
	ref := metav1.GetControllerOf(obj)
	if ref == nil || ref.Kind != "Pooler" || ref.Name != pooler.Name {
		t.Errorf("%s %s owner = %+v, want Pooler %s", kind, obj.GetName(), ref, pooler.Name)
	}
}

func TestPoolerReconcileCreatesOwnedResources(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := baseCluster()
	pooler := basePooler()
	r := poolerReconciler(t, cluster, pooler)

	reconcilePooler(t, r, pooler)

	key := types.NamespacedName{Namespace: "default", Name: pooler.Name}
	deploy := &appsv1.Deployment{}
	if err := r.Get(ctx, key, deploy); err != nil {
		t.Fatalf("deployment: %v", err)
	}
	assertOwnedByPooler(t, "Deployment", deploy, pooler)
	svc := &corev1.Service{}
	if err := r.Get(ctx, key, svc); err != nil {
		t.Fatalf("service: %v", err)
	}
	assertOwnedByPooler(t, "Service", svc, pooler)
	sa := &corev1.ServiceAccount{}
	if err := r.Get(ctx, key, sa); err != nil {
		t.Fatalf("service account: %v", err)
	}
	assertOwnedByPooler(t, "ServiceAccount", sa, pooler)
	role := &rbacv1.Role{}
	if err := r.Get(ctx, key, role); err != nil {
		t.Fatalf("role: %v", err)
	}
	assertOwnedByPooler(t, "Role", role, pooler)
	if len(role.Rules) != 1 || !slices.Equal(role.Rules[0].Resources, []string{"poolers"}) ||
		!slices.Equal(role.Rules[0].ResourceNames, []string{pooler.Name}) ||
		!slices.Equal(role.Rules[0].Verbs, []string{"get", "watch", "list"}) {
		t.Errorf("role rules = %+v", role.Rules)
	}
	binding := &rbacv1.RoleBinding{}
	if err := r.Get(ctx, key, binding); err != nil {
		t.Fatalf("role binding: %v", err)
	}
	assertOwnedByPooler(t, "RoleBinding", binding, pooler)
	if binding.RoleRef.Name != pooler.Name || len(binding.Subjects) != 1 || binding.Subjects[0].Name != pooler.Name {
		t.Errorf("role binding = %+v", binding)
	}

	admin := &corev1.Secret{}
	adminKey := types.NamespacedName{Namespace: "default", Name: pooler.Name + "-admin"}
	if err := r.Get(ctx, adminKey, admin); err != nil {
		t.Fatalf("admin secret: %v", err)
	}
	assertOwnedByPooler(t, "Secret", admin, pooler)
	password := string(admin.Data["password"])
	if password == "" {
		t.Fatal("admin password empty")
	}

	clientCert, err := getCertificate(t, r.Client, pooler.Name+"-client")
	if err != nil {
		t.Fatalf("client certificate: %v", err)
	}
	assertOwnedByPooler(t, "Certificate", clientCert, pooler)
	if cn, _, _ := unstructured.NestedString(clientCert.Object, "spec", "commonName"); cn != webserver.PoolerCommonName {
		t.Errorf("client CN = %q", cn)
	}
	if usages, _, _ := unstructured.NestedStringSlice(clientCert.Object, "spec", "usages"); !slices.Equal(usages, []string{"client auth"}) {
		t.Errorf("client usages = %v", usages)
	}
	if issuer, _, _ := unstructured.NestedString(clientCert.Object, "spec", "issuerRef", "name"); issuer != cluster.Name+"-ca" {
		t.Errorf("client issuer = %q", issuer)
	}
	if secret, _, _ := unstructured.NestedString(clientCert.Object, "spec", "secretName"); secret != pooler.Name+"-client" {
		t.Errorf("client secretName = %q", secret)
	}

	server, err := getCertificate(t, r.Client, pooler.Name+"-server")
	if err != nil {
		t.Fatalf("server certificate: %v", err)
	}
	assertOwnedByPooler(t, "Certificate", server, pooler)
	dnsNames, _, _ := unstructured.NestedStringSlice(server.Object, "spec", "dnsNames")
	for _, want := range []string{pooler.Name, pooler.Name + ".default", pooler.Name + ".default.svc"} {
		if !slices.Contains(dnsNames, want) {
			t.Errorf("server dnsNames = %v, missing %s", dnsNames, want)
		}
	}
	if issuer, _, _ := unstructured.NestedString(server.Object, "spec", "issuerRef", "name"); issuer != cluster.Name+"-ca" {
		t.Errorf("server issuer = %q", issuer)
	}

	reconcilePooler(t, r, pooler)
	if err := r.Get(ctx, adminKey, admin); err != nil {
		t.Fatal(err)
	}
	if string(admin.Data["password"]) != password {
		t.Error("admin password regenerated on second reconcile")
	}
}

func TestPoolerUserSuppliedCertificatesSkipIssuance(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := baseCluster()
	pooler := basePooler()
	pooler.Spec.Certificates = &mysqlv1alpha1.PoolerCertificates{
		ServerTLSSecret: "my-server",
		ClientTLSSecret: "my-client",
	}
	r := poolerReconciler(t, cluster, pooler)

	reconcilePooler(t, r, pooler)

	for _, name := range []string{pooler.Name + "-client", pooler.Name + "-server"} {
		if _, err := getCertificate(t, r.Client, name); !apierrors.IsNotFound(err) {
			t.Errorf("certificate %s: err = %v, want not found", name, err)
		}
	}
	deploy := &appsv1.Deployment{}
	if err := r.Get(ctx, types.NamespacedName{Namespace: "default", Name: pooler.Name}, deploy); err != nil {
		t.Fatal(err)
	}
	spec := deploy.Spec.Template.Spec
	if got := volumeSecretName(spec, "/etc/cnmsql/pooler/client-tls"); got != "my-client" {
		t.Errorf("client-tls secret = %q", got)
	}
	if got := volumeSecretName(spec, "/etc/cnmsql/pooler/server-tls"); got != "my-server" {
		t.Errorf("server-tls secret = %q", got)
	}
}

func TestPoolerPDBOnlyWithMultipleInstances(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cluster := baseCluster()
	pooler := basePooler()
	r := poolerReconciler(t, cluster, pooler)
	key := types.NamespacedName{Namespace: "default", Name: pooler.Name}

	reconcilePooler(t, r, pooler)
	if err := r.Get(ctx, key, &policyv1.PodDisruptionBudget{}); !apierrors.IsNotFound(err) {
		t.Fatalf("instances 1: PDB err = %v, want not found", err)
	}

	current := &mysqlv1alpha1.Pooler{}
	if err := r.Get(ctx, key, current); err != nil {
		t.Fatal(err)
	}
	two := int32(2)
	current.Spec.Instances = &two
	if err := r.Update(ctx, current); err != nil {
		t.Fatal(err)
	}
	reconcilePooler(t, r, pooler)
	pdb := &policyv1.PodDisruptionBudget{}
	if err := r.Get(ctx, key, pdb); err != nil {
		t.Fatalf("instances 2: PDB: %v", err)
	}
	assertOwnedByPooler(t, "PodDisruptionBudget", pdb, pooler)
	if pdb.Spec.MaxUnavailable == nil || pdb.Spec.MaxUnavailable.IntValue() != 1 {
		t.Errorf("maxUnavailable = %v", pdb.Spec.MaxUnavailable)
	}
	if pdb.Spec.Selector.MatchLabels[poolerLabel] != pooler.Name {
		t.Errorf("selector = %v", pdb.Spec.Selector)
	}

	one := int32(1)
	if err := r.Get(ctx, key, current); err != nil {
		t.Fatal(err)
	}
	current.Spec.Instances = &one
	if err := r.Update(ctx, current); err != nil {
		t.Fatal(err)
	}
	reconcilePooler(t, r, pooler)
	if err := r.Get(ctx, key, &policyv1.PodDisruptionBudget{}); !apierrors.IsNotFound(err) {
		t.Fatalf("scaled back to 1: PDB err = %v, want not found", err)
	}
}

func TestPoolerPodMonitor(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	key := types.NamespacedName{Namespace: "default", Name: testPoolerName}

	cluster := baseCluster()
	pooler := basePooler()
	pooler.Spec.Monitoring = &mysqlv1alpha1.PoolerMonitoringConfiguration{EnablePodMonitor: true}
	r := poolerReconciler(t, cluster, pooler)
	r.podMonitorAvailable = true
	reconcilePooler(t, r, pooler)

	pm := &monitoringv1.PodMonitor{}
	if err := r.Get(ctx, key, pm); err != nil {
		t.Fatalf("PodMonitor: %v", err)
	}
	assertOwnedByPooler(t, "PodMonitor", pm, pooler)
	if pm.Spec.Selector.MatchLabels[poolerLabel] != pooler.Name {
		t.Errorf("selector = %v", pm.Spec.Selector)
	}
	if len(pm.Spec.PodMetricsEndpoints) != 1 {
		t.Fatalf("endpoints = %+v", pm.Spec.PodMetricsEndpoints)
	}
	ep := pm.Spec.PodMetricsEndpoints[0]
	if ep.Port == nil || *ep.Port != metricsPortName || ep.Path != "/metrics" {
		t.Errorf("endpoint = %+v", ep)
	}
	deploy := &appsv1.Deployment{}
	if err := r.Get(ctx, key, deploy); err != nil {
		t.Fatal(err)
	}
	main := findContainer(deploy.Spec.Template.Spec.Containers, poolerContainerName)
	if !slices.ContainsFunc(main.Ports, func(p corev1.ContainerPort) bool {
		return p.Name == metricsPortName && p.ContainerPort == 6070
	}) {
		t.Errorf("container ports = %+v, want metrics 6070", main.Ports)
	}

	unavailable := poolerReconciler(t, baseCluster(), basePoolerWithMonitoring())
	reconcilePooler(t, unavailable, basePoolerWithMonitoring())
	if err := unavailable.Get(ctx, key, &monitoringv1.PodMonitor{}); !apierrors.IsNotFound(err) {
		t.Errorf("CRD unavailable: PodMonitor err = %v, want not found", err)
	}
}

func basePoolerWithMonitoring() *mysqlv1alpha1.Pooler {
	p := basePooler()
	p.Spec.Monitoring = &mysqlv1alpha1.PoolerMonitoringConfiguration{EnablePodMonitor: true}
	return p
}

func TestPoolerClusterMissing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pooler := basePooler()
	pooler.Status.Servers = []mysqlv1alpha1.PoolerServer{{
		Hostgroup: mysqlv1alpha1.PoolerHostgroupWriter, Instance: "x", Host: "x", Port: 3306,
		State: mysqlv1alpha1.PoolerServerOnline, Weight: 1,
	}}
	r := poolerReconciler(t, pooler)

	reconcilePooler(t, r, pooler)

	key := types.NamespacedName{Namespace: "default", Name: pooler.Name}
	got := &mysqlv1alpha1.Pooler{}
	if err := r.Get(ctx, key, got); err != nil {
		t.Fatal(err)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, mysqlv1alpha1.PoolerConditionReady)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != "ClusterNotFound" {
		t.Errorf("Ready condition = %+v", cond)
	}
	if len(got.Status.Servers) != 0 {
		t.Errorf("servers = %+v, want cleared", got.Status.Servers)
	}
	if err := r.Get(ctx, key, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
		t.Errorf("deployment err = %v, want not found", err)
	}
	if err := r.Get(ctx, key, &corev1.ServiceAccount{}); !apierrors.IsNotFound(err) {
		t.Errorf("service account err = %v, want not found", err)
	}
}
