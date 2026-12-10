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
	"maps"
	"strings"

	monitoringv1 "github.com/prometheus-operator/prometheus-operator/pkg/apis/monitoring/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/webserver"
)

// defaultPoolerImage is the ProxySQL image a Pooler runs when neither
// spec.imageName nor the operator's --pooler-image flag names one (design 046
// section 7): the cnmsql-built ProxySQL image from the containers repo.
// renovate: datasource=docker depName=ghcr.io/cnmsql/cnmsql-proxysql
const defaultPoolerImage = "ghcr.io/cnmsql/cnmsql-proxysql:3.0.13"

const (
	poolerContainerName = "proxysql"
	managerPoolerCmd    = "pooler"
	poolerMainPort      = 3306 // container listens 6033, Service maps 3306
	poolerReadOnlyPort  = 3307 // container listens 6034
	poolerHealthPort    = 8081
	poolerMetricsPort   = 6070 // ProxySQL REST /metrics
	poolerLabel         = mysqlv1alpha1.PoolerLabelName

	// ProxySQL's own listeners inside the pod. The admin interface (6032) is
	// bound to 127.0.0.1 by the manager and never exposed.
	poolerContainerMainPort     = 6033
	poolerContainerReadOnlyPort = 6034

	poolerMainPortName     = "rw"
	poolerReadOnlyPortName = "ro"
	poolerHealthPortName   = "health"

	// poolerAdminPasswordKey is the key of the ProxySQL admin password in the
	// <pooler>-admin Secret.
	poolerAdminPasswordKey = "password"

	// poolerUID runs ProxySQL as the image's proxysql user (uid 999), never root.
	poolerUID                 = int64(999)
	poolerGracePeriodSeconds  = int64(60)
	poolerDataVolumeName      = "proxysql-data"
	poolerDataPath            = "/var/lib/proxysql"
	poolerConfigRoot          = "/etc/cnmsql/pooler"
	poolerAdminVolumeName     = "admin"
	poolerClientTLSVolumeName = "client-tls"
	poolerServerTLSVolumeName = "server-tls"
	poolerCAVolumeName        = "ca"
	poolerMonitorVolumeName   = "monitor"
)

func poolerAdminSecretName(pooler *mysqlv1alpha1.Pooler) string {
	return pooler.Name + "-admin"
}

// poolerClientTLSSecretName is the Secret holding the pooler's client
// certificate (CN cnmsql-pooler): the user's, or the one the operator issues.
func poolerClientTLSSecretName(pooler *mysqlv1alpha1.Pooler) string {
	if c := pooler.Spec.Certificates; c != nil && c.ClientTLSSecret != "" {
		return c.ClientTLSSecret
	}
	return pooler.Name + "-client"
}

// poolerServerTLSSecretName is the Secret holding the client-facing
// certificate: the user's, or the one the operator issues.
func poolerServerTLSSecretName(pooler *mysqlv1alpha1.Pooler) string {
	if c := pooler.Spec.Certificates; c != nil && c.ServerTLSSecret != "" {
		return c.ServerTLSSecret
	}
	return pooler.Name + "-server"
}

// poolerMonitorSecretName is the Secret of the cnmsql_pooler_monitor account,
// shared by every Pooler of the Cluster.
func poolerMonitorSecretName(cluster *mysqlv1alpha1.Cluster) string {
	return cluster.Name + "-pooler-monitor"
}

// clusterCASecretName is the Secret of the CA that signs the Cluster's server
// certificates (and the CA Issuer the pooler's certificates are issued from),
// following the same naming as the cluster plan.
func clusterCASecretName(cluster *mysqlv1alpha1.Cluster) string {
	if c := cluster.Spec.Certificates; c != nil && c.ServerCASecret != "" {
		return c.ServerCASecret
	}
	return cluster.Name + "-ca"
}

func clusterCAIssuerName(cluster *mysqlv1alpha1.Cluster) string {
	return cluster.Name + "-ca"
}

func poolerInstances(pooler *mysqlv1alpha1.Pooler) int32 {
	if pooler.Spec.Instances == nil {
		return 1
	}
	return *pooler.Spec.Instances
}

func poolerImage(r *PoolerReconciler, pooler *mysqlv1alpha1.Pooler) string {
	if pooler.Spec.ImageName != "" {
		return pooler.Spec.ImageName
	}
	if r.PoolerImageName != "" {
		return r.PoolerImageName
	}
	return defaultPoolerImage
}

// poolerSelector selects a pooler's pods. Pooler pods deliberately carry no
// Cluster label: the Cluster controller lists pods and ServiceAccounts by that
// label and must not mistake them for instances.
func poolerSelector(pooler *mysqlv1alpha1.Pooler) map[string]string {
	return map[string]string{poolerLabel: pooler.Name}
}

func poolerLabels(pooler *mysqlv1alpha1.Pooler) map[string]string {
	return map[string]string{
		appLabelKey:                   appLabelValue,
		"app.kubernetes.io/instance":  pooler.Name,
		"app.kubernetes.io/component": "pooler",
		poolerLabel:                   pooler.Name,
	}
}

func poolerSecretVolume(name, secretName string) corev1.Volume {
	return corev1.Volume{Name: name, VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
		SecretName: secretName,
	}}}
}

func (r *PoolerReconciler) buildDeployment(pooler *mysqlv1alpha1.Pooler, cluster *mysqlv1alpha1.Cluster) *appsv1.Deployment {
	labels := poolerLabels(pooler)
	podLabels := map[string]string{}
	podAnnotations := map[string]string{}
	if t := pooler.Spec.Template; t != nil {
		for k, v := range t.ObjectMeta.Labels {
			if !reservedLabelKey(k) {
				podLabels[k] = v
			}
		}
		maps.Copy(podAnnotations, t.ObjectMeta.Annotations)
	}
	// The operator's labels win: the selector depends on them.
	maps.Copy(podLabels, labels)

	ports := []corev1.ContainerPort{
		{Name: poolerMainPortName, ContainerPort: poolerContainerMainPort},
	}
	if pooler.ReadOnlyPortEnabled() {
		ports = append(ports, corev1.ContainerPort{Name: poolerReadOnlyPortName, ContainerPort: poolerContainerReadOnlyPort})
	}
	ports = append(ports,
		corev1.ContainerPort{Name: poolerHealthPortName, ContainerPort: poolerHealthPort},
		corev1.ContainerPort{Name: metricsPortName, ContainerPort: poolerMetricsPort},
	)

	mounts := []corev1.VolumeMount{
		{Name: scratchVolumeName, MountPath: scratchMountPath},
		{Name: poolerDataVolumeName, MountPath: poolerDataPath},
		{Name: poolerAdminVolumeName, MountPath: poolerConfigRoot + "/admin", ReadOnly: true},
		{Name: poolerClientTLSVolumeName, MountPath: poolerConfigRoot + "/client-tls", ReadOnly: true},
		{Name: poolerServerTLSVolumeName, MountPath: poolerConfigRoot + "/server-tls", ReadOnly: true},
		{Name: poolerCAVolumeName, MountPath: poolerConfigRoot + "/ca", ReadOnly: true},
		{Name: poolerMonitorVolumeName, MountPath: poolerConfigRoot + "/monitor", ReadOnly: true},
	}

	runAsNonRoot := true
	uid := poolerUID
	gracePeriod := poolerGracePeriodSeconds
	allowEscalation := false
	readOnlyRoot := false
	containerSecurity := &corev1.SecurityContext{
		AllowPrivilegeEscalation: &allowEscalation,
		ReadOnlyRootFilesystem:   &readOnlyRoot,
	}

	main := corev1.Container{
		Name:    poolerContainerName,
		Image:   poolerImage(r, pooler),
		Command: []string{managerBinary, managerPoolerCmd, "run"},
		Env: []corev1.EnvVar{
			{Name: "POOLER_NAME", Value: pooler.Name},
			{Name: "POOLER_NAMESPACE", Value: pooler.Namespace},
			{Name: "CLUSTER_NAME", Value: cluster.Name},
			{Name: "POD_NAME", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.name"}}},
		},
		Ports:        ports,
		VolumeMounts: mounts,
		ReadinessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
				Path: "/readyz",
				Port: intstr.FromInt32(poolerHealthPort),
			}},
			PeriodSeconds:    2,
			TimeoutSeconds:   5,
			FailureThreshold: 3,
		},
		LivenessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
				Path: "/healthz",
				Port: intstr.FromInt32(poolerHealthPort),
			}},
			PeriodSeconds:    10,
			TimeoutSeconds:   5,
			FailureThreshold: 6,
		},
		// The manager pauses ProxySQL and waits for client connections to
		// drain, bounded by the termination grace period.
		Lifecycle: &corev1.Lifecycle{PreStop: &corev1.LifecycleHandler{Exec: &corev1.ExecAction{
			Command: []string{managerBinary, managerPoolerCmd, "prestop"},
		}}},
		SecurityContext: containerSecurity,
	}

	podSpec := corev1.PodSpec{
		ServiceAccountName:            pooler.Name,
		TerminationGracePeriodSeconds: &gracePeriod,
		SecurityContext: &corev1.PodSecurityContext{
			RunAsNonRoot: &runAsNonRoot,
			RunAsUser:    &uid,
			RunAsGroup:   &uid,
			FSGroup:      &uid,
		},
		InitContainers: []corev1.Container{{
			Name:            bootstrapControllerName,
			Image:           r.OperatorImageName,
			Command:         []string{operatorManagerBinary},
			Args:            []string{managerBootstrapCmd, managerBinary},
			VolumeMounts:    []corev1.VolumeMount{{Name: scratchVolumeName, MountPath: scratchMountPath}},
			SecurityContext: containerSecurity,
		}},
		Containers: []corev1.Container{main},
		Volumes: []corev1.Volume{
			{Name: scratchVolumeName, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
			{Name: poolerDataVolumeName, VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
			poolerSecretVolume(poolerAdminVolumeName, poolerAdminSecretName(pooler)),
			poolerSecretVolume(poolerClientTLSVolumeName, poolerClientTLSSecretName(pooler)),
			poolerSecretVolume(poolerServerTLSVolumeName, poolerServerTLSSecretName(pooler)),
			// Only ca.crt: the CA Secret may also hold the CA's private key.
			caCertVolume(poolerCAVolumeName, clusterCASecretName(cluster)),
			poolerSecretVolume(poolerMonitorVolumeName, poolerMonitorSecretName(cluster)),
		},
	}
	// The bootstrap-controller pulls the operator image, which may sit in the
	// same private registry as the Cluster's instance images.
	for _, pullSecret := range cluster.Spec.ImagePullSecrets {
		podSpec.ImagePullSecrets = append(podSpec.ImagePullSecrets, corev1.LocalObjectReference{Name: pullSecret.Name})
	}
	// spec.template fields apply directly (Ruling R2): the API exposes only
	// the scheduling and resource knobs, not a full pod template.
	if t := pooler.Spec.Template; t != nil {
		podSpec.Containers[0].Resources = t.Resources
		podSpec.Affinity = t.Affinity
		podSpec.NodeSelector = t.NodeSelector
		podSpec.Tolerations = t.Tolerations
	}

	replicas := poolerInstances(pooler)
	maxUnavailable := intstr.FromInt32(0)
	maxSurge := intstr.FromInt32(1)
	deploy := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: pooler.Name, Namespace: pooler.Namespace, Labels: labels},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: poolerSelector(pooler)},
			Strategy: appsv1.DeploymentStrategy{
				Type: appsv1.RollingUpdateDeploymentStrategyType,
				RollingUpdate: &appsv1.RollingUpdateDeployment{
					MaxUnavailable: &maxUnavailable,
					MaxSurge:       &maxSurge,
				},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: podLabels, Annotations: podAnnotations},
				Spec:       podSpec,
			},
		},
	}
	setDeploymentAPIDefaults(deploy)
	return deploy
}

// reservedLabelKey reports whether a label key belongs to the operator: the
// cnmsql.co domain and its subdomains (mysql.cnmsql.co, ...), and the
// application name. User template labels must not set them, or pooler pods
// could join a Cluster's selectors.
func reservedLabelKey(key string) bool {
	if key == appLabelKey {
		return true
	}
	domain, _, found := strings.Cut(key, "/")
	if !found {
		return false
	}
	return domain == "cnmsql.co" || strings.HasSuffix(domain, ".cnmsql.co")
}

// setDeploymentAPIDefaults fills in the fields the API server defaults, so the
// built Deployment equals the stored one when nothing changed and reconcile
// sends no Update.
func setDeploymentAPIDefaults(deploy *appsv1.Deployment) {
	spec := &deploy.Spec
	if spec.RevisionHistoryLimit == nil {
		spec.RevisionHistoryLimit = new(int32(10))
	}
	if spec.ProgressDeadlineSeconds == nil {
		spec.ProgressDeadlineSeconds = new(int32(600))
	}
	pod := &spec.Template.Spec
	if pod.RestartPolicy == "" {
		pod.RestartPolicy = corev1.RestartPolicyAlways
	}
	if pod.DNSPolicy == "" {
		pod.DNSPolicy = corev1.DNSClusterFirst
	}
	if pod.SchedulerName == "" {
		pod.SchedulerName = corev1.DefaultSchedulerName
	}
	if pod.SecurityContext == nil {
		pod.SecurityContext = &corev1.PodSecurityContext{}
	}
	if pod.EnableServiceLinks == nil {
		pod.EnableServiceLinks = ptr.To(corev1.DefaultEnableServiceLinks)
	}
	if pod.DeprecatedServiceAccount == "" {
		pod.DeprecatedServiceAccount = pod.ServiceAccountName
	}
	for i := range pod.Volumes {
		if s := pod.Volumes[i].Secret; s != nil && s.DefaultMode == nil {
			s.DefaultMode = ptr.To(corev1.SecretVolumeSourceDefaultMode)
		}
	}
	for i := range pod.InitContainers {
		setContainerAPIDefaults(&pod.InitContainers[i])
	}
	for i := range pod.Containers {
		setContainerAPIDefaults(&pod.Containers[i])
	}
}

func setContainerAPIDefaults(c *corev1.Container) {
	if c.TerminationMessagePath == "" {
		c.TerminationMessagePath = corev1.TerminationMessagePathDefault
	}
	if c.TerminationMessagePolicy == "" {
		c.TerminationMessagePolicy = corev1.TerminationMessageReadFile
	}
	if c.ImagePullPolicy == "" {
		c.ImagePullPolicy = defaultPullPolicy(c.Image)
	}
	for i := range c.Ports {
		if c.Ports[i].Protocol == "" {
			c.Ports[i].Protocol = corev1.ProtocolTCP
		}
	}
	for i := range c.Env {
		if f := c.Env[i].ValueFrom; f != nil && f.FieldRef != nil && f.FieldRef.APIVersion == "" {
			f.FieldRef.APIVersion = "v1"
		}
	}
	for _, probe := range []*corev1.Probe{c.ReadinessProbe, c.LivenessProbe, c.StartupProbe} {
		if probe == nil {
			continue
		}
		if probe.TimeoutSeconds == 0 {
			probe.TimeoutSeconds = 1
		}
		if probe.PeriodSeconds == 0 {
			probe.PeriodSeconds = 10
		}
		if probe.SuccessThreshold == 0 {
			probe.SuccessThreshold = 1
		}
		if probe.FailureThreshold == 0 {
			probe.FailureThreshold = 3
		}
		if probe.HTTPGet != nil && probe.HTTPGet.Scheme == "" {
			probe.HTTPGet.Scheme = corev1.URISchemeHTTP
		}
	}
}

// defaultPullPolicy mirrors the API server: Always for an untagged or :latest
// image, IfNotPresent otherwise (a digest counts as pinned).
func defaultPullPolicy(image string) corev1.PullPolicy {
	if strings.Contains(image, "@") {
		return corev1.PullIfNotPresent
	}
	name := image[strings.LastIndex(image, "/")+1:]
	_, tag, tagged := strings.Cut(name, ":")
	if !tagged || tag == "latest" {
		return corev1.PullAlways
	}
	return corev1.PullIfNotPresent
}

func (r *PoolerReconciler) buildService(pooler *mysqlv1alpha1.Pooler) *corev1.Service {
	ports := []corev1.ServicePort{{
		Name:       poolerMainPortName,
		Protocol:   corev1.ProtocolTCP,
		Port:       poolerMainPort,
		TargetPort: intstr.FromInt32(poolerContainerMainPort),
	}}
	if pooler.ReadOnlyPortEnabled() {
		ports = append(ports, corev1.ServicePort{
			Name:       poolerReadOnlyPortName,
			Protocol:   corev1.ProtocolTCP,
			Port:       poolerReadOnlyPort,
			TargetPort: intstr.FromInt32(poolerContainerReadOnlyPort),
		})
	}
	labels := poolerLabels(pooler)
	var annotations map[string]string
	// Fields the API server defaults are set here so an unchanged Service
	// compares equal and reconcile sends no Update. A template may override
	// them.
	spec := corev1.ServiceSpec{
		Type:                  corev1.ServiceTypeClusterIP,
		SessionAffinity:       corev1.ServiceAffinityNone,
		InternalTrafficPolicy: ptr.To(corev1.ServiceInternalTrafficPolicyCluster),
	}
	if t := pooler.Spec.ServiceTemplate; t != nil {
		if meta := t.ObjectMeta; meta != nil {
			labels = mergeStringMaps(labels, meta.Labels)
			annotations = mergeStringMaps(annotations, meta.Annotations)
		}
		applyServiceSpecTemplate(&spec, t.Spec)
	}
	// The operator owns the selector, the ports and its own labels.
	maps.Copy(labels, poolerLabels(pooler))
	spec.Selector = poolerSelector(pooler)
	spec.Ports = ports
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:        pooler.Name,
			Namespace:   pooler.Namespace,
			Labels:      labels,
			Annotations: annotations,
		},
		Spec: spec,
	}
}

// ensurePoolerRBAC gives the pooler pods an identity that may read only their
// own Pooler.
func (r *PoolerReconciler) ensurePoolerRBAC(ctx context.Context, pooler *mysqlv1alpha1.Pooler) error {
	labels := poolerLabels(pooler)
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: pooler.Name, Namespace: pooler.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, sa, func() error {
		sa.Labels = labels
		return controllerutil.SetControllerReference(pooler, sa, r.Scheme)
	}); err != nil {
		return err
	}

	role := &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: pooler.Name, Namespace: pooler.Namespace}}
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, role, func() error {
		role.Labels = labels
		role.Rules = []rbacv1.PolicyRule{{
			APIGroups:     []string{mysqlv1alpha1.GroupVersion.Group},
			Resources:     []string{"poolers"},
			Verbs:         []string{verbGet, verbWatch, "list"},
			ResourceNames: []string{pooler.Name},
		}}
		return controllerutil.SetControllerReference(pooler, role, r.Scheme)
	}); err != nil {
		return err
	}

	binding := &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: pooler.Name, Namespace: pooler.Namespace}}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, binding, func() error {
		binding.Labels = labels
		binding.RoleRef = rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: pooler.Name}
		binding.Subjects = []rbacv1.Subject{{
			Kind:      rbacv1.ServiceAccountKind,
			Name:      pooler.Name,
			Namespace: pooler.Namespace,
		}}
		return controllerutil.SetControllerReference(pooler, binding, r.Scheme)
	})
	return err
}

// ensurePoolerAdminSecret creates the ProxySQL admin password once. It is never
// rotated by reconcile: the running ProxySQL holds it.
func (r *PoolerReconciler) ensurePoolerAdminSecret(ctx context.Context, pooler *mysqlv1alpha1.Pooler) error {
	secret := &corev1.Secret{}
	key := types.NamespacedName{Namespace: pooler.Namespace, Name: poolerAdminSecretName(pooler)}
	err := r.Get(ctx, key, secret)
	if err == nil && len(secret.Data[poolerAdminPasswordKey]) > 0 {
		return nil
	}
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	password, genErr := randomPassword()
	if genErr != nil {
		return genErr
	}
	if apierrors.IsNotFound(err) {
		secret = &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, Labels: poolerLabels(pooler)},
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{poolerAdminPasswordKey: []byte(password)},
		}
		if err := controllerutil.SetControllerReference(pooler, secret, r.Scheme); err != nil {
			return err
		}
		return r.Create(ctx, secret)
	}
	before := secret.DeepCopy()
	if secret.Data == nil {
		secret.Data = map[string][]byte{}
	}
	secret.Data[poolerAdminPasswordKey] = []byte(password)
	return r.Patch(ctx, secret, client.MergeFrom(before))
}

// ensurePoolerCertificates issues the pooler's client and server certificates
// from the Cluster's CA Issuer, skipping each one the user supplies.
//
//nolint:goconst // cert-manager spec field names read clearer inline.
func (r *PoolerReconciler) ensurePoolerCertificates(
	ctx context.Context, pooler *mysqlv1alpha1.Pooler, cluster *mysqlv1alpha1.Cluster,
) error {
	certs := pooler.Spec.Certificates
	issuerRef := map[string]any{"name": clusterCAIssuerName(cluster), "kind": issuerGVK.Kind}
	labels := poolerLabels(pooler)
	if certs == nil || certs.ClientTLSSecret == "" {
		if err := ensureCertManagerResource(ctx, r.Client, r.Scheme, pooler, labels, pooler.Name+"-client", map[string]any{
			"secretName":  poolerClientTLSSecretName(pooler),
			"duration":    "2160h",
			"renewBefore": "1440h",
			// The instance control API lets this name call the pooler routes only.
			"commonName": webserver.PoolerCommonName,
			"usages":     []any{"client auth"},
			"issuerRef":  issuerRef,
		}, certificateGVK); err != nil {
			return err
		}
	}
	if certs != nil && certs.ServerTLSSecret != "" {
		return nil
	}
	svc := pooler.Name
	ns := pooler.Namespace
	return ensureCertManagerResource(ctx, r.Client, r.Scheme, pooler, labels, pooler.Name+"-server", map[string]any{
		"secretName":  poolerServerTLSSecretName(pooler),
		"duration":    "2160h",
		"renewBefore": "1440h",
		"commonName":  svc + "." + ns + ".svc",
		"dnsNames": []any{
			svc,
			svc + "." + ns,
			svc + "." + ns + ".svc",
			svc + "." + ns + ".svc.cluster.local",
		},
		"usages":    []any{"server auth"},
		"issuerRef": issuerRef,
	}, certificateGVK)
}

// ensurePoolerTLSSecretOwnership makes the Pooler an owner of the TLS Secrets
// cert-manager writes for the operator-issued certificates, so they are
// garbage-collected with it: the client Secret holds a certificate that may
// read every proxied account's password hash and must not outlive the Pooler.
// User-supplied Secrets are never touched, and a Secret not issued yet is not
// an error. Only metadata.ownerReferences is patched, and only when missing.
func (r *PoolerReconciler) ensurePoolerTLSSecretOwnership(
	ctx context.Context, pooler *mysqlv1alpha1.Pooler,
) error {
	certs := pooler.Spec.Certificates
	var names []string
	if certs == nil || certs.ClientTLSSecret == "" {
		names = append(names, poolerClientTLSSecretName(pooler))
	}
	if certs == nil || certs.ServerTLSSecret == "" {
		names = append(names, poolerServerTLSSecretName(pooler))
	}
	for _, name := range names {
		secret := &corev1.Secret{}
		if err := r.Get(ctx, types.NamespacedName{Namespace: pooler.Namespace, Name: name}, secret); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return err
		}
		if metav1.IsControlledBy(secret, pooler) || hasOwnerUID(secret.OwnerReferences, pooler.UID) {
			continue
		}
		before := secret.DeepCopy()
		secret.OwnerReferences = append(secret.OwnerReferences, metav1.OwnerReference{
			APIVersion:         mysqlv1alpha1.GroupVersion.String(),
			Kind:               "Pooler",
			Name:               pooler.Name,
			UID:                pooler.UID,
			BlockOwnerDeletion: new(true),
			Controller:         new(false),
		})
		if err := r.Patch(ctx, secret, client.MergeFrom(before)); err != nil {
			return err
		}
	}
	return nil
}

func hasOwnerUID(refs []metav1.OwnerReference, uid types.UID) bool {
	for _, ref := range refs {
		if ref.UID == uid {
			return true
		}
	}
	return false
}

func (r *PoolerReconciler) ensurePoolerDeployment(
	ctx context.Context, pooler *mysqlv1alpha1.Pooler, cluster *mysqlv1alpha1.Cluster,
) error {
	deploy := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: pooler.Name, Namespace: pooler.Namespace}}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, deploy, func() error {
		desired := r.buildDeployment(pooler, cluster)
		deploy.Labels = desired.Labels
		deploy.Spec = desired.Spec
		return controllerutil.SetControllerReference(pooler, deploy, r.Scheme)
	})
	return err
}

func (r *PoolerReconciler) ensurePoolerService(ctx context.Context, pooler *mysqlv1alpha1.Pooler) error {
	service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: pooler.Name, Namespace: pooler.Namespace}}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, service, func() error {
		desired := r.buildService(pooler)
		service.Labels = desired.Labels
		service.Annotations = desired.Annotations
		// Preserve what the API server allocated: the ClusterIP and its IP
		// families.
		current := service.Spec
		service.Spec = desired.Spec
		service.Spec.ClusterIP = current.ClusterIP
		service.Spec.ClusterIPs = current.ClusterIPs
		service.Spec.IPFamilies = current.IPFamilies
		service.Spec.IPFamilyPolicy = current.IPFamilyPolicy
		return controllerutil.SetControllerReference(pooler, service, r.Scheme)
	})
	return err
}

// ensurePoolerPDB keeps at most one pooler pod voluntarily disrupted at a time
// when there is more than one; a single pod gets no PDB so node drains are
// never blocked.
func (r *PoolerReconciler) ensurePoolerPDB(ctx context.Context, pooler *mysqlv1alpha1.Pooler) error {
	pdb := &policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Name: pooler.Name, Namespace: pooler.Namespace}}
	if poolerInstances(pooler) <= 1 {
		err := r.Delete(ctx, pdb)
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, pdb, func() error {
		maxUnavailable := intstr.FromInt32(1)
		pdb.Labels = poolerLabels(pooler)
		pdb.Spec = policyv1.PodDisruptionBudgetSpec{
			MaxUnavailable: &maxUnavailable,
			Selector:       &metav1.LabelSelector{MatchLabels: poolerSelector(pooler)},
		}
		return controllerutil.SetControllerReference(pooler, pdb, r.Scheme)
	})
	return err
}

func (r *PoolerReconciler) ensurePoolerPodMonitor(ctx context.Context, pooler *mysqlv1alpha1.Pooler) error {
	enabled := pooler.Spec.Monitoring != nil && pooler.Spec.Monitoring.EnablePodMonitor
	// Without the Prometheus Operator CRD there is nothing to create or
	// clean up.
	if !r.podMonitorAvailable {
		if enabled && r.Recorder != nil {
			r.Recorder.Eventf(pooler, corev1.EventTypeWarning, "PodMonitorUnavailable",
				"spec.monitoring.enablePodMonitor is set but the PodMonitor CRD (Prometheus Operator) is not installed")
		}
		return nil
	}
	podMonitor := &monitoringv1.PodMonitor{ObjectMeta: metav1.ObjectMeta{Name: pooler.Name, Namespace: pooler.Namespace}}
	if !enabled {
		err := r.Delete(ctx, podMonitor)
		if apierrors.IsNotFound(err) {
			return nil
		}
		return err
	}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, podMonitor, func() error {
		port := metricsPortName
		podMonitor.Labels = poolerLabels(pooler)
		podMonitor.Spec = monitoringv1.PodMonitorSpec{
			Selector: metav1.LabelSelector{MatchLabels: poolerSelector(pooler)},
			PodMetricsEndpoints: []monitoringv1.PodMetricsEndpoint{{
				Port:     &port,
				Path:     "/metrics",
				Interval: "30s",
			}},
			NamespaceSelector: monitoringv1.NamespaceSelector{MatchNames: []string{pooler.Namespace}},
			PodTargetLabels:   []string{poolerLabel},
			JobLabel:          poolerLabel,
		}
		return controllerutil.SetControllerReference(pooler, podMonitor, r.Scheme)
	})
	return err
}
