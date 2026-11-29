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
	"crypto/sha256"
	"encoding/hex"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/pkg/management/mysql/user"
)

const (
	// poolerMonitorUser is the privilege-less account ProxySQL's monitor
	// connects and pings with. It is not in user.IsReservedUser, like
	// cnmsql_dump: the operator provisions it through the user API, which
	// refuses reserved names. Tenants cannot claim it, since
	// v1alpha1.IsReservedRoleName rejects the cnmsql_ prefix.
	poolerMonitorUser = "cnmsql_pooler_monitor"
	poolerMonitorHost = "%"

	// poolerMonitorAppliedAnnotation on the monitor Secret holds a fingerprint
	// of the password last applied on the primary, so a steady state sends no
	// SQL and a password edited by hand is applied again.
	poolerMonitorAppliedAnnotation = "mysql.cnmsql.co/pooler-monitor-applied"
)

// ensurePoolerMonitorSecret creates the <cluster>-pooler-monitor Secret with a
// random password if it is missing. It is owned by the Cluster, so every
// Pooler of the Cluster shares it and it outlives any one Pooler. Reconcile
// never rotates it.
func (r *PoolerReconciler) ensurePoolerMonitorSecret(ctx context.Context, cluster *mysqlv1alpha1.Cluster) error {
	secret := &corev1.Secret{}
	key := types.NamespacedName{Namespace: cluster.Namespace, Name: poolerMonitorSecretName(cluster)}
	err := r.Get(ctx, key, secret)
	if err == nil && len(secret.Data[corev1.BasicAuthPasswordKey]) > 0 {
		return nil
	}
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	password, genErr := randomPassword()
	if genErr != nil {
		return genErr
	}
	data := map[string][]byte{
		corev1.BasicAuthUsernameKey: []byte(poolerMonitorUser),
		corev1.BasicAuthPasswordKey: []byte(password),
	}
	if apierrors.IsNotFound(err) {
		secret = &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, Labels: labelsFor(cluster, "", "")},
			Type:       corev1.SecretTypeOpaque,
			Data:       data,
		}
		if err := controllerutil.SetControllerReference(cluster, secret, r.Scheme); err != nil {
			return err
		}
		return r.Create(ctx, secret)
	}
	before := secret.DeepCopy()
	secret.Data = data
	return r.Patch(ctx, secret, client.MergeFrom(before))
}

// reconcilePoolerMonitorAccount makes sure cnmsql_pooler_monitor@'%' exists on
// the primary, with no grants and the password in the monitor Secret. Like
// the dump account it goes through the instance manager's user API and
// reaches replicas through replication. It only writes when the account is
// missing or the Secret's password was never applied.
//
// A replica cluster's primary is read-only and gets its accounts from the
// source, so nothing is applied there.
func (r *PoolerReconciler) reconcilePoolerMonitorAccount(ctx context.Context, cluster *mysqlv1alpha1.Cluster) error {
	primary := cluster.Status.CurrentPrimary
	if primary == "" || switchoverInProgress(cluster) || cluster.IsReplica() {
		return nil
	}
	secret := &corev1.Secret{}
	key := types.NamespacedName{Namespace: cluster.Namespace, Name: poolerMonitorSecretName(cluster)}
	if err := r.Get(ctx, key, secret); err != nil {
		return err
	}
	password := string(secret.Data[corev1.BasicAuthPasswordKey])
	if password == "" {
		return fmt.Errorf("secret %s has no password", key.Name)
	}
	fingerprint := passwordFingerprint(password)

	control := r.controlClient()
	users, err := control.ListUsers(ctx, cluster, primary)
	if err != nil {
		return fmt.Errorf("list users on %s: %w", primary, err)
	}
	exists := false
	for _, u := range users.Users {
		if u.Name == poolerMonitorUser && u.Host == poolerMonitorHost {
			exists = true
			break
		}
	}
	if exists && secret.Annotations[poolerMonitorAppliedAnnotation] == fingerprint {
		return nil
	}

	// CREATE USER IF NOT EXISTS leaves an existing account alone, so the
	// ALTER after it is what sets the password in every case.
	if err := control.CreateUser(ctx, cluster, primary, user.CreateUserRequest{
		Name:       poolerMonitorUser,
		Host:       poolerMonitorHost,
		Password:   password,
		RequireTLS: requireTLSNone,
	}); err != nil {
		return fmt.Errorf("create %s on %s: %w", poolerMonitorUser, primary, err)
	}
	if err := control.AlterUser(ctx, cluster, primary, user.AlterUserRequest{
		Name:     poolerMonitorUser,
		Host:     poolerMonitorHost,
		Password: &password,
	}); err != nil {
		return fmt.Errorf("alter %s on %s: %w", poolerMonitorUser, primary, err)
	}

	before := secret.DeepCopy()
	if secret.Annotations == nil {
		secret.Annotations = map[string]string{}
	}
	secret.Annotations[poolerMonitorAppliedAnnotation] = fingerprint
	if err := r.Patch(ctx, secret, client.MergeFrom(before)); err != nil {
		return err
	}
	logf.FromContext(ctx).Info("Applied the pooler monitor account", "primary", primary)
	return nil
}

// passwordFingerprint identifies a password without revealing it. It is only
// stored on the Secret that holds the password itself.
func passwordFingerprint(password string) string {
	sum := sha256.Sum256([]byte(password))
	return hex.EncodeToString(sum[:8])
}
