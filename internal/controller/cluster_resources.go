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
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/internal/controller/topology"
	"github.com/cnmsql/cnmsql/pkg/engine"
	mysqlconfig "github.com/cnmsql/cnmsql/pkg/management/mysql/config"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/slowlog"
)

var (
	issuerGVK = schema.GroupVersionKind{
		Group:   "cert-manager.io",
		Version: "v1",
		Kind:    "Issuer",
	}
	certificateGVK = schema.GroupVersionKind{
		Group:   "cert-manager.io",
		Version: "v1",
		Kind:    "Certificate",
	}
)

// accountSecret is a credential Secret whose password backs a MySQL account
// nothing re-applies: root, app, backup or control.
type accountSecret struct {
	name string
	data map[string]string
}

// accountSecrets lists the cluster's account Secrets the operator generates. A
// user-supplied root or app Secret is not listed: the operator never creates
// it.
func accountSecrets(cluster *mysqlv1alpha1.Cluster, plan clusterPlan) []accountSecret {
	var secrets []accountSecret
	if cluster.Spec.RootPasswordSecret == nil {
		secrets = append(secrets, accountSecret{plan.RootSecretName, map[string]string{corev1.BasicAuthUsernameKey: "root"}})
	}
	// On recovery the application user comes from the restored data, so no app
	// secret is generated; only initdb provisions one.
	if initdb := cluster.Spec.Bootstrap.InitDB; initdb != nil && initdb.Secret == nil {
		user := initdb.Owner
		if user == "" {
			user = "app"
		}
		secrets = append(secrets, accountSecret{plan.AppSecretName, map[string]string{corev1.BasicAuthUsernameKey: user}})
	}
	return append(secrets,
		accountSecret{plan.BackupSecretName, map[string]string{corev1.BasicAuthUsernameKey: backupUser}},
		accountSecret{plan.ControlSecretName, map[string]string{corev1.BasicAuthUsernameKey: controlUser}},
	)
}

func (r *ClusterReconciler) ensureCredentials(ctx context.Context, cluster *mysqlv1alpha1.Cluster, plan clusterPlan) error {
	// On a cluster with bootstrapped instances the MySQL accounts already hold
	// the account Secrets' passwords. A Secret that is missing now was deleted
	// (by hand, or by a GitOps or External Secrets tool), and a freshly
	// generated password would match no account: the instance managers would
	// lose their control connection and the whole cluster would drop out of
	// service within minutes (issue #140). Such a Secret is not regenerated;
	// the rest of the reconcile carries on — the running instance managers keep
	// the password they last read, and failover must keep working — and the
	// Cluster reports it as Degraded (see missingCredentialSecrets). The dump
	// Secret is exempt — the operator re-applies that account from its Secret —
	// and the replication Secret is unused.
	missing, err := r.missingCredentialSecrets(ctx, cluster, plan)
	if err != nil {
		return err
	}
	for _, name := range missing {
		logf.FromContext(ctx).Info("Not regenerating missing credential Secret of a bootstrapped cluster", "secret", name)
		if r.Recorder != nil {
			r.Recorder.Eventf(cluster, corev1.EventTypeWarning, "CredentialSecretMissing",
				"Credential Secret %s is missing; %s", name, missingCredentialAdvice)
		}
	}
	for _, secret := range accountSecrets(cluster, plan) {
		if slices.Contains(missing, secret.name) {
			continue
		}
		if err := r.ensurePasswordSecret(ctx, cluster, secret.name, secret.data); err != nil {
			return err
		}
	}
	if err := r.ensurePasswordSecret(ctx, cluster, plan.ReplicationSecret, map[string]string{corev1.BasicAuthUsernameKey: replicationUser}); err != nil {
		return err
	}
	// The logical-backup account's password. It is not mounted in the instance
	// Pods (adding it would change their spec and restart them on an operator
	// upgrade); the instance managers read it through the API (design 030).
	return r.ensurePasswordSecret(ctx, cluster, dumpAccountSecretName(cluster), map[string]string{corev1.BasicAuthUsernameKey: engine.DumpAccountName})
}

// missingCredentialAdvice is what a missing account Secret asks of the user.
const missingCredentialAdvice = "the bootstrapped MySQL accounts still use its previous password, " +
	"so it must be restored, not regenerated; new instances cannot bootstrap and restarted ones cannot start until it is"

// missingCredentialSecrets lists the account Secrets that are missing on a
// cluster with bootstrapped instances: deleted Secrets the operator must not
// regenerate. It is empty while no instance is bootstrapped yet, since a
// cluster still initializing its first volume has nothing to lose.
func (r *ClusterReconciler) missingCredentialSecrets(ctx context.Context, cluster *mysqlv1alpha1.Cluster, plan clusterPlan) ([]string, error) {
	bootstrapped, err := r.hasBootstrappedInstances(ctx, cluster)
	if err != nil || !bootstrapped {
		return nil, err
	}
	var missing []string
	for _, secret := range accountSecrets(cluster, plan) {
		err := r.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: secret.name}, &corev1.Secret{})
		switch {
		case err == nil:
		case apierrors.IsNotFound(err):
			missing = append(missing, secret.name)
		default:
			return nil, err
		}
	}
	return missing, nil
}

// hasBootstrappedInstances reports whether any of the cluster's data volumes
// holds a bootstrapped data directory: the MySQL accounts exist and were
// seeded with the credential Secrets' passwords.
func (r *ClusterReconciler) hasBootstrappedInstances(ctx context.Context, cluster *mysqlv1alpha1.Cluster) (bool, error) {
	pvcs := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, pvcs,
		client.InNamespace(cluster.Namespace),
		client.MatchingLabels{clusterLabel: cluster.Name}); err != nil {
		return false, err
	}
	for i := range pvcs.Items {
		if pvcBootstrapped(&pvcs.Items[i]) {
			return true, nil
		}
	}
	return false, nil
}

// ensurePasswordSecret creates the named credential Secret with a generated
// password, and heals an existing one that is missing expected keys (a partially
// written object, or one left behind with only part of its data). Keys that are
// already populated are never rewritten: the password is the live MySQL
// credential and regenerating it would lock the operator out of its own users.
func (r *ClusterReconciler) ensurePasswordSecret(ctx context.Context, cluster *mysqlv1alpha1.Cluster, name string, data map[string]string) error {
	secret := &corev1.Secret{}
	err := r.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: name}, secret)
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	exists := err == nil

	missing := map[string][]byte{}
	for key, value := range data {
		if len(secret.Data[key]) == 0 {
			missing[key] = []byte(value)
		}
	}
	if len(secret.Data["password"]) == 0 {
		password, err := randomPassword()
		if err != nil {
			return err
		}
		missing["password"] = []byte(password)
	}
	if exists && len(missing) == 0 {
		return nil
	}

	if !exists {
		secret = &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: cluster.Namespace,
				Labels:    labelsFor(cluster, "", ""),
			},
			Type: corev1.SecretTypeOpaque,
			Data: missing,
		}
		if err := controllerutil.SetControllerReference(cluster, secret, r.Scheme); err != nil {
			return err
		}
		return r.Create(ctx, secret)
	}

	before := secret.DeepCopy()
	if secret.Data == nil {
		secret.Data = map[string][]byte{}
	}
	maps.Copy(secret.Data, missing)
	return r.Patch(ctx, secret, client.MergeFrom(before))
}

func randomPassword() (string, error) {
	var buf [24]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf[:]), nil
}

func (r *ClusterReconciler) ensureConfigMap(ctx context.Context, cluster *mysqlv1alpha1.Cluster, plan clusterPlan, inst instancePlan) error {
	rendered, err := r.renderMyCnf(cluster, plan, inst, plan.instanceNames(cluster))
	if err != nil {
		return err
	}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Name:      inst.ConfigMapName,
		Namespace: cluster.Namespace,
	}}
	_, err = controllerutil.CreateOrUpdate(ctx, r.Client, cm, func() error {
		cm.Labels = labelsFor(cluster, inst.Name, roleOf(inst))
		cm.Data = map[string]string{"my.cnf": rendered}
		return controllerutil.SetControllerReference(cluster, cm, r.Scheme)
	})
	return err
}

func (r *ClusterReconciler) renderMyCnf(cluster *mysqlv1alpha1.Cluster, plan clusterPlan, inst instancePlan, memberNames []string) (string, error) {
	return r.renderMyCnfWithParams(cluster, plan, inst, memberNames, nil)
}

// renderMyCnfWithParams renders the my.cnf with a caller-supplied user-parameter
// map. A nil override uses spec.mysql.parameters. The template-hash render uses
// the Template record (design/043) so a runtime-applied parameter change never
// moves the pod template hash, while the rendered my.cnf itself always carries
// the desired spec values.
func (r *ClusterReconciler) renderMyCnfWithParams(cluster *mysqlv1alpha1.Cluster, plan clusterPlan, inst instancePlan, memberNames []string, userParams map[string]string) (string, error) {
	role := mysqlconfig.RolePrimary
	if !inst.IsPrimary {
		role = mysqlconfig.RoleReplica
	}
	plugins, err := mysqlconfig.PluginLibraries(
		cluster.Spec.MySQL.Plugins, cluster.ResolvedFlavor() == mysqlv1alpha1.FlavorMariaDB)
	if err != nil {
		return "", fmt.Errorf("spec.mysql.plugins: %w", err)
	}
	cfg := &mysqlconfig.ServerConfig{
		ServerID:     inst.ServerID,
		Version:      plan.ServerVersion,
		Role:         role,
		DataDir:      dataDir,
		Socket:       socketPath,
		SlowLogFile:  filepath.Join(filepath.Dir(socketPath), slowlog.FileName),
		Port:         3306,
		ReportHost:   inst.ServiceName,
		BinlogFormat: cluster.Spec.MySQL.BinlogFormat,
		AdminAddress: mysqlconfig.DefaultAdminAddress,
		AdminPort:    mysqlconfig.DefaultAdminPort,
		// Configure mysqld transport TLS so replicas and clients can connect over
		// TLS. Whether to require it is left to the user (require_secure_transport
		// is no longer operator-managed).
		TLS: mysqlconfig.TLSPaths{
			CA:   topology.ClientCAPath + "/ca.crt",
			Cert: topology.ServerTLSPath + "/tls.crt",
			Key:  topology.ServerTLSPath + "/tls.key",
		},
		UserParameters:  userParametersOrSpec(cluster, userParams),
		PluginLibraries: plugins,
		Archiving:       archivingConfig(cluster),
	}
	r.topologyReconciler(cluster).ConfigureServer(cluster, topology.ServerConfigInput{
		InstanceName: inst.Name,
		MemberNames:  memberNames,
	}, cfg)

	// Apply engine-specific capability overrides after ConfigureServer has
	// set topology-dependent fields. These flags override what applyVersionDefaults
	// derived from the version string, which gives correct results for MySQL but
	// wrong answers for MariaDB (version.Version assumes MySQL semantics).
	clusterEng := engine.MustForFlavor(engine.Flavor(cluster.ResolvedFlavor()))
	ver, err := clusterEng.ParseServerVersion(plan.ServerVersion)
	if err != nil {
		return "", fmt.Errorf("parsing server version %q: %w", plan.ServerVersion, err)
	}
	cfg.HasAdminInterface = clusterEng.HasAdminInterface(ver)
	cfg.HasExtraPort = clusterEng.HasExtraPort()
	cfg.HasSuperReadOnly = clusterEng.HasSuperReadOnly()
	cfg.HasLogReplicaUpdates = clusterEng.HasLogReplicaUpdates(ver)
	naming := clusterEng.SemiSync(ver)
	cfg.SemiSyncNaming = &naming
	cfg.GTIDSettings = clusterEng.GTIDConfigSettings()

	return cfg.Render()
}

// archivingConfig resolves the my.cnf durability/RPO settings for continuous
// binlog archiving, applying defaults when the API server has not (e.g. in unit
// tests building the spec directly).
func archivingConfig(cluster *mysqlv1alpha1.Cluster) mysqlconfig.Archiving {
	ca := cluster.ContinuousArchiving()
	if ca == nil || !ca.Enabled {
		return mysqlconfig.Archiving{}
	}
	maxSize := int(ca.MaxBinlogSizeMB)
	if maxSize <= 0 {
		maxSize = 16
	}
	expire := int(ca.BinlogExpireSeconds)
	if expire < 0 {
		expire = 0
	} else if ca.BinlogExpireSeconds == 0 {
		expire = 604800
	}
	return mysqlconfig.Archiving{
		Enabled:             true,
		MaxBinlogSizeMB:     maxSize,
		BinlogExpireSeconds: expire,
	}
}

// ensurePVC reconciles the instance's data PVC, growing its storage request when
// spec.storage.size increases (Kubernetes never allows shrinking). It returns
// needsRoll=true when the volume has a pending node-side resize that cannot
// complete while it stays mounted — see ShouldResizeInUseVolumes — so the caller
// must recycle the Pod to finish the expansion.
//
// snapshot, when set, is the VolumeSnapshot a recovering primary's volume is
// created from (design 045).
func (r *ClusterReconciler) ensurePVC(
	ctx context.Context, cluster *mysqlv1alpha1.Cluster, inst instancePlan, snapshot *snapshotRecoveryPlan,
) (bool, error) {
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name:      inst.PVCName,
		Namespace: cluster.Namespace,
	}}
	if err := r.Get(ctx, client.ObjectKeyFromObject(pvc), pvc); err != nil {
		if !apierrors.IsNotFound(err) {
			return false, err
		}
		spec, err := pvcSpec(cluster.Spec.Storage)
		if err != nil {
			return false, err
		}
		pvc.Labels = labelsFor(cluster, inst.Name, roleOf(inst))
		pvc.Annotations = map[string]string{pvcStatusAnnotation: pvcStatusInitializing}
		pvc.Spec = spec
		if snapshot != nil {
			applySnapshotSource(&pvc.Spec, snapshot)
		}
		if err := controllerutil.SetControllerReference(cluster, pvc, r.Scheme); err != nil {
			return false, err
		}
		return false, r.Create(ctx, pvc)
	}
	if err := checkSnapshotSource(pvc, snapshot); err != nil {
		return false, err
	}

	// A volume from before bootstrap Jobs was bootstrapped by its Pod's init
	// container. Record that, so the state no longer depends on the annotation
	// being absent.
	if _, ok := pvc.Annotations[pvcStatusAnnotation]; !ok {
		before := pvc.DeepCopy()
		if pvc.Annotations == nil {
			pvc.Annotations = map[string]string{}
		}
		pvc.Annotations[pvcStatusAnnotation] = pvcStatusReady
		if err := r.Patch(ctx, pvc, client.MergeFrom(before)); err != nil {
			return false, err
		}
	}

	if cluster.Spec.Storage.Size == "" {
		return false, nil
	}
	desired, err := resource.ParseQuantity(cluster.Spec.Storage.Size)
	if err != nil {
		return false, err
	}
	current := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
	if current.Cmp(desired) < 0 {
		before := pvc.DeepCopy()
		if pvc.Spec.Resources.Requests == nil {
			pvc.Spec.Resources.Requests = corev1.ResourceList{}
		}
		pvc.Spec.Resources.Requests[corev1.ResourceStorage] = desired
		if err := r.Patch(ctx, pvc, client.MergeFrom(before)); err != nil {
			return false, err
		}
	}

	// With an online-expandable backend the kubelet grows the filesystem in place
	// and no roll is needed. When ResizeInUseVolumes is false the backend cannot,
	// so the resize parks in a pending condition until the volume is detached:
	// signal the caller to recycle the Pod and let the new mount complete it.
	if !cluster.ShouldResizeInUseVolumes() && pvcResizePending(pvc) {
		return true, nil
	}
	return false, nil
}

// rollForResize recycles the instance Pod so a pending volume resize can
// complete on the new mount. It mirrors ensurePod's roll contract: it returns
// rolled=true only when it deletes (or finds already terminating) the Pod, so the
// caller stops the pass and requeues; allowRoll=false defers the action (the
// primary is rolled last). A missing Pod is not an error — ensurePod will create
// it and the fresh mount completes the resize.
func (r *ClusterReconciler) rollForResize(ctx context.Context, cluster *mysqlv1alpha1.Cluster, inst instancePlan, allowRoll bool) (bool, error) {
	if !allowRoll {
		return false, nil
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name:      inst.Name,
		Namespace: cluster.Namespace,
	}}
	if err := r.Get(ctx, client.ObjectKeyFromObject(pod), pod); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	if pod.DeletionTimestamp != nil {
		return true, nil
	}
	if err := r.Delete(ctx, pod); err != nil {
		return false, err
	}
	if r.Recorder != nil {
		r.Recorder.Eventf(cluster, corev1.EventTypeNormal, "VolumeResize",
			"Recreating instance %s to complete an offline volume resize", inst.Name)
	}
	return true, nil
}

// pvcResizePending reports whether a PVC has a resize that Kubernetes has not yet
// finished applying to the underlying filesystem: either the volume-level
// expansion is still in progress (Resizing) or it is done and waiting on a
// node-side filesystem grow that only happens on (re)mount (FileSystemResizePending).
func pvcResizePending(pvc *corev1.PersistentVolumeClaim) bool {
	for _, condition := range pvc.Status.Conditions {
		if condition.Status != corev1.ConditionTrue {
			continue
		}
		switch condition.Type {
		case corev1.PersistentVolumeClaimResizing,
			corev1.PersistentVolumeClaimFileSystemResizePending:
			return true
		}
	}
	return false
}

func pvcSpec(storage mysqlv1alpha1.StorageConfiguration) (corev1.PersistentVolumeClaimSpec, error) {
	spec := corev1.PersistentVolumeClaimSpec{
		AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
	}
	if storage.PersistentVolumeClaimTemplate != nil {
		spec = *storage.PersistentVolumeClaimTemplate.DeepCopy()
	}
	if storage.StorageClass != nil {
		spec.StorageClassName = storage.StorageClass
	}
	if storage.Size != "" {
		quantity, err := resource.ParseQuantity(storage.Size)
		if err != nil {
			return corev1.PersistentVolumeClaimSpec{}, err
		}
		if spec.Resources.Requests == nil {
			spec.Resources.Requests = corev1.ResourceList{}
		}
		spec.Resources.Requests[corev1.ResourceStorage] = quantity
	}
	if spec.Resources.Requests.Storage().IsZero() {
		return corev1.PersistentVolumeClaimSpec{}, fmt.Errorf("spec.storage.size or spec.storage.pvcTemplate.resources.requests.storage is required")
	}
	return spec, nil
}

// ensureInstanceService reconciles the per-instance headless Service used for
// stable DNS and the instance manager's report_host.
func (r *ClusterReconciler) ensureInstanceService(ctx context.Context, cluster *mysqlv1alpha1.Cluster, inst instancePlan) error {
	service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{
		Name:      inst.ServiceName,
		Namespace: cluster.Namespace,
	}}
	_, err := controllerutil.CreateOrUpdate(ctx, r.Client, service, func() error {
		service.Labels = labelsFor(cluster, inst.Name, roleOf(inst))
		service.Spec.ClusterIP = corev1.ClusterIPNone
		service.Spec.Selector = map[string]string{instanceLabel: inst.Name}
		service.Spec.Ports = servicePorts()
		service.Spec.PublishNotReadyAddresses = true
		return controllerutil.SetControllerReference(cluster, service, r.Scheme)
	})
	return err
}

func servicePorts() []corev1.ServicePort {
	return []corev1.ServicePort{
		{Name: mysqlPortName, Port: 3306, TargetPort: intstr.FromString(mysqlPortName)},
		{Name: "control", Port: 8080, TargetPort: intstr.FromString("control")},
	}
}

// podAnnotationsOwnedElsewhere are the instance Pod annotations that are not
// part of the Pod template, so ensurePod keeps whatever value they hold:
//   - fencing is set by users or by a cold volumeSnapshot Backup, and read by
//     reconcileFencing;
//   - snapshot-fence names the cold volumeSnapshot Backup that set fencing,
//     so its release clears only a fence it set;
//   - unreachable-since is stamped and cleared by the routing guard;
//   - reload-applied records the reload token an instance already applied;
//   - the force-quorum-members and force-group-rebootstrap doorbells are
//     stamped by the guard and cleared by the in-Pod reconciler once it acted;
//   - the group-observation doorbell is published by the in-Pod reconciler.
var podAnnotationsOwnedElsewhere = []string{
	fencingAnnotation,
	snapshotFenceAnnotation,
	unreachableSinceAnnotation,
	reloadAppliedAnnotation,
	forceQuorumMembersAnnotation,
	forceGroupRebootstrapAnnotation,
	groupObservationAnnotation,
}

// ensurePod reconciles the instance Pod. It returns rolled=true when it deleted
// the Pod to apply a template change (config, seed, scale): that is the
// destructive rolling action the caller must serialise, stopping the pass and
// requeueing so the next ordinal is not rolled until this one is fully ready
// again. Creates and metadata patches are non-destructive and report rolled=false.
//
// allowRoll gates the destructive delete: when false, a Pod that needs a template
// change is left in place (rolled=false) so the caller can defer it — this is how
// the elected primary is rolled last, after every replica.
func (r *ClusterReconciler) ensurePod(ctx context.Context, cluster *mysqlv1alpha1.Cluster, plan clusterPlan, inst instancePlan, allowRoll bool) (bool, error) {
	labels := labelsFor(cluster, inst.Name, roleOf(inst))
	spec := r.podSpec(cluster, plan, inst)
	annotations, err := r.podAnnotations(cluster, plan, inst, labels, spec)
	if err != nil {
		return false, err
	}

	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name:      inst.Name,
		Namespace: cluster.Namespace,
	}}
	if err := r.Get(ctx, client.ObjectKeyFromObject(pod), pod); err != nil {
		if !apierrors.IsNotFound(err) {
			return false, err
		}
		pod.Labels = labels
		pod.Annotations = annotations
		pod.Spec = spec
		if err := controllerutil.SetControllerReference(cluster, pod, r.Scheme); err != nil {
			return false, err
		}
		return false, r.Create(ctx, pod)
	}
	if pod.DeletionTimestamp != nil {
		return false, nil
	}
	// The routable label is owned by the fencing reconcile, not the pod template;
	// preserve the live value so this pass does not silently un-fence a Pod.
	if v, ok := pod.Labels[routableLabel]; ok {
		labels[routableLabel] = v
	}
	// Annotations other passes own are not part of the template: keep their live
	// values. Dropping one erases its signal, and the owner writing it back
	// queues the Cluster again, so the two alternate in a reconcile storm.
	for _, key := range podAnnotationsOwnedElsewhere {
		if v, ok := pod.Annotations[key]; ok {
			annotations[key] = v
		}
	}
	if pod.Annotations[podTemplateHashAnnotation] != annotations[podTemplateHashAnnotation] {
		if !allowRoll {
			// The Pod needs a template change but rolling it is deferred (the primary
			// is rolled last); leave it in place for a later pass.
			return false, nil
		}
		if err := r.Delete(ctx, pod); err != nil {
			return false, err
		}
		logf.FromContext(ctx).Info("Deleted Pod to apply a template change",
			"pod", pod.Name, "instance", inst.Name)
		if r.Recorder != nil {
			r.Recorder.Eventf(cluster, corev1.EventTypeNormal, "PodTemplateRoll",
				"Deleted Pod %s to apply a template change", pod.Name)
		}
		return true, nil
	}
	if !maps.Equal(pod.Labels, labels) || !maps.Equal(pod.Annotations, annotations) {
		before := pod.DeepCopy()
		pod.Labels = labels
		pod.Annotations = annotations
		return false, r.Patch(ctx, pod, client.MergeFrom(before))
	}
	return false, nil
}

func (r *ClusterReconciler) podAnnotations(cluster *mysqlv1alpha1.Cluster, plan clusterPlan, inst instancePlan, labels map[string]string, spec corev1.PodSpec) (map[string]string, error) {
	config, err := r.renderMyCnf(cluster, plan, inst, plan.instanceNames(cluster))
	if err != nil {
		return nil, err
	}
	configHash, err := hashObject(config)
	if err != nil {
		return nil, err
	}
	annotations := map[string]string{}
	if cluster.Spec.InheritedMetadata != nil {
		maps.Copy(annotations, cluster.Spec.InheritedMetadata.Annotations)
	}
	annotations[configMapAnnotation] = inst.ConfigMapName
	annotations[configHashAnnotation] = configHash
	stablePlan := plan
	stablePlan.PrimaryName = instanceName(cluster, 1)
	stableInst := stablePlan.instanceFor(cluster, inst.Ordinal)
	// The group seed list is derived from the member set, so it changes on every
	// scale. Seeds are only consulted by a member at join time (and are runtime
	// settable), so rolling existing members just to rewrite them is needless
	// churn. Render the stable hash with a canonical single-member seed list so a
	// scale change does not move the template hash of the existing members; new
	// members are still created with the full, current seed list via ensureConfigMap.
	// The template hash is rendered from the Template record, not the spec: a
	// parameter the instances already applied at runtime must not roll them.
	stableConfig, err := r.renderMyCnfWithParams(cluster, stablePlan, stableInst, []string{stableInst.Name}, templateHashParameters(cluster))
	if err != nil {
		return nil, err
	}
	stableConfigHash, err := hashObject(stableConfig)
	if err != nil {
		return nil, err
	}
	templateLabels := maps.Clone(labels)
	delete(templateLabels, roleLabel)
	templateAnnotations := maps.Clone(annotations)
	templateAnnotations[configHashAnnotation] = stableConfigHash
	// A template epoch bump marks a change the Template map cannot express
	// (a runtime-applied parameter was removed), so it must move the hash even
	// though the rendered basis did not change. Epoch 0 is omitted: adding the
	// annotation unconditionally would roll every Pod on the operator upgrade
	// that introduced it.
	if epoch := templateHashEpoch(cluster); epoch > 0 {
		templateAnnotations[paramsEpochAnnotation] = strconv.Itoa(epoch)
	}
	templateHash, err := hashObject(struct {
		Labels      map[string]string
		Annotations map[string]string
		Spec        corev1.PodSpec
		Restart     string
	}{
		Labels:      templateLabels,
		Annotations: templateAnnotations,
		Spec:        restartTriggeringPodSpec(cluster, stablePlan, stableInst, spec),
		// Folding the user-requested restart token into the template hash makes a
		// bump roll every Pod through the existing hash-mismatch path.
		Restart: cluster.Annotations[restartAnnotation],
	})
	if err != nil {
		return nil, err
	}
	annotations[podTemplateHashAnnotation] = templateHash
	return annotations, nil
}

func restartTriggeringPodSpec(cluster *mysqlv1alpha1.Cluster, stablePlan clusterPlan, stableInst instancePlan, actual corev1.PodSpec) corev1.PodSpec {
	stable := actual.DeepCopy()
	stableTemplate := (&ClusterReconciler{}).podSpec(cluster, stablePlan, stableInst)
	if len(stable.InitContainers) == len(stableTemplate.InitContainers) {
		for i := range stable.InitContainers {
			stable.InitContainers[i].Args = stableTemplate.InitContainers[i].Args
		}
	}
	// Normalize the bootstrap-controller init container image to a constant so
	// an operator image bump does not change the pod template hash and trigger a
	// simultaneous Pod restart across every instance. Stale instance detection is
	// handled by the dedicated operator upgrade reconcile path (cluster_upgrade.go).
	if len(stable.InitContainers) > 0 {
		stable.InitContainers[0].Image = "operator"
	}
	if len(stable.Containers) == len(stableTemplate.Containers) {
		for i := range stable.Containers {
			stable.Containers[i].Args = stableTemplate.Containers[i].Args
		}
	}
	return *stable
}

func hashObject(value any) (string, error) {
	payload, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:]), nil
}

// roleOf maps an instance to its role label value.
func roleOf(inst instancePlan) string {
	if inst.IsPrimary {
		return rolePrimary
	}
	return roleReplica
}

func labelsFor(cluster *mysqlv1alpha1.Cluster, instanceName, role string) map[string]string {
	labels := map[string]string{
		"app.kubernetes.io/name":      appLabelValue,
		"app.kubernetes.io/instance":  cluster.Name,
		"app.kubernetes.io/component": "mysql",
		clusterLabel:                  cluster.Name,
		podMonitorClusterLabel:        cluster.Name,
	}
	if cluster.Spec.InheritedMetadata != nil {
		maps.Copy(labels, cluster.Spec.InheritedMetadata.Labels)
	}
	if instanceName != "" {
		labels[instanceLabel] = instanceName
		labels[roleLabel] = role
		// Routable by default; fencing flips this to "false" to drop the Pod from
		// the routing Services. The live value is preserved across pod reconciles.
		labels[routableLabel] = routableTrue
	}
	return labels
}

// userParametersOrSpec returns the override when set, else the spec parameters.
func userParametersOrSpec(cluster *mysqlv1alpha1.Cluster, override map[string]string) map[string]string {
	if override != nil {
		return override
	}
	return cluster.Spec.MySQL.Parameters
}

// templateHashParameters returns the user parameters the pod template hash is
// rendered from. Without a record the basis is the spec, matching the previous
// hashing behavior; with a record the Template map is the basis verbatim —
// even when it is empty, because an empty basis is what the existing pods were
// hashed with when the spec had no parameters at seed time.
func templateHashParameters(cluster *mysqlv1alpha1.Cluster) map[string]string {
	state := loadParametersState(cluster)
	if state == nil {
		return nil
	}
	if state.Template == nil {
		return map[string]string{}
	}
	return state.Template
}

// paramsEpochAnnotation carries the parameters state's TemplateEpoch in the
// pod template hash inputs. See design/043.
const paramsEpochAnnotation = "cnmsql.cnmsql.co/params-epoch"

// templateHashEpoch returns the state record's TemplateEpoch, or 0 without a
// record.
func templateHashEpoch(cluster *mysqlv1alpha1.Cluster) int {
	state := loadParametersState(cluster)
	if state == nil {
		return 0
	}
	return state.TemplateEpoch
}
