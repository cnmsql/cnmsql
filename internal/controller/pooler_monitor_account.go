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
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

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

	// passwordFingerprintScheme prefixes a fingerprint made by
	// newPasswordFingerprint. An annotation without it (written by an earlier
	// version) never matches, so the account is applied once more.
	passwordFingerprintScheme = "pbkdf2-sha256"
	// passwordFingerprintIterations is low for a stored password hash: the
	// fingerprint only sits on the Secret that holds the password itself, and
	// it is checked on every Pooler reconcile.
	passwordFingerprintIterations = 4096
	passwordFingerprintSaltLen    = 16
	passwordFingerprintKeyLen     = 16

	// poolerMonitorEnabledKey in the monitor Secret is "true" while the account
	// is known to exist on the primary with the Secret's password, "false"
	// otherwise (e.g. on a replica cluster). The in-pod manager reads it.
	poolerMonitorEnabledKey = "enabled"
	poolerMonitorEnabled    = "true"
	poolerMonitorDisabled   = "false"

	// poolerMonitorCheckInterval bounds how often the account's existence is
	// checked on the primary once it is applied.
	poolerMonitorCheckInterval = 10 * time.Minute
	// poolerMonitorRetryInterval is the least time between two attempts on
	// the primary after one failed, so an unreachable primary is not asked on
	// every reconcile.
	poolerMonitorRetryInterval = 30 * time.Second
)

// ensurePoolerMonitorSecret creates the <cluster>-pooler-monitor Secret with a
// random password if it is missing, and reports whether it did. It is owned by
// the Cluster, so every Pooler of the Cluster shares it and it outlives any one
// Pooler. Reconcile never rotates it. It starts with enabled "false": the
// account is not known to exist until reconcilePoolerMonitorAccount applies it.
func (r *PoolerReconciler) ensurePoolerMonitorSecret(ctx context.Context, cluster *mysqlv1alpha1.Cluster) (bool, error) {
	secret := &corev1.Secret{}
	key := types.NamespacedName{Namespace: cluster.Namespace, Name: poolerMonitorSecretName(cluster)}
	err := r.Get(ctx, key, secret)
	if err == nil && len(secret.Data[corev1.BasicAuthPasswordKey]) > 0 {
		return false, nil
	}
	if err != nil && !apierrors.IsNotFound(err) {
		return false, err
	}
	password, genErr := randomPassword()
	if genErr != nil {
		return false, genErr
	}
	data := map[string][]byte{
		corev1.BasicAuthUsernameKey: []byte(poolerMonitorUser),
		corev1.BasicAuthPasswordKey: []byte(password),
		poolerMonitorEnabledKey:     []byte(poolerMonitorDisabled),
	}
	if apierrors.IsNotFound(err) {
		secret = &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, Labels: labelsFor(cluster, "", "")},
			Type:       corev1.SecretTypeOpaque,
			Data:       data,
		}
		if err := controllerutil.SetControllerReference(cluster, secret, r.Scheme); err != nil {
			return false, err
		}
		return true, r.Create(ctx, secret)
	}
	before := secret.DeepCopy()
	secret.Data = data
	return true, r.Patch(ctx, secret, client.MergeFrom(before))
}

// reconcilePoolerMonitorAccount makes sure cnmsql_pooler_monitor@'%' exists on
// the primary, with no grants and the password in the monitor Secret, and
// keeps the Secret's enabled key saying whether it does. Like the dump account
// it goes through the instance manager's user API and reaches replicas through
// replication.
//
// While the Secret's password is the one last applied and it says enabled, the
// existence check (ListUsers) runs at most every poolerMonitorCheckInterval per
// Cluster, and no SQL is sent in between. A freshly created Secret is always
// checked. After a failed attempt the primary is left alone for
// poolerMonitorRetryInterval.
//
// A replica cluster's primary is read-only and gets its accounts from the
// source, so the account cannot be applied there: the Secret says enabled
// "false" until the Cluster is promoted.
func (r *PoolerReconciler) reconcilePoolerMonitorAccount(
	ctx context.Context, control PoolerControlClient, cluster *mysqlv1alpha1.Cluster, secretCreated bool,
) error {
	secret := &corev1.Secret{}
	key := types.NamespacedName{Namespace: cluster.Namespace, Name: poolerMonitorSecretName(cluster)}
	if err := r.Get(ctx, key, secret); err != nil {
		return err
	}
	if cluster.IsReplica() {
		return r.setPoolerMonitorSecretState(ctx, secret, poolerMonitorDisabled, "")
	}
	primary := cluster.Status.CurrentPrimary
	if primary == "" || switchoverInProgress(cluster) {
		return nil
	}
	password := string(secret.Data[corev1.BasicAuthPasswordKey])
	if password == "" {
		return fmt.Errorf("secret %s has no password", key.Name)
	}
	current := secret.Annotations[poolerMonitorAppliedAnnotation]
	matches := passwordFingerprintMatches(current, password)
	applied := matches && string(secret.Data[poolerMonitorEnabledKey]) == poolerMonitorEnabled
	if !r.monitorCheckDue(cluster.UID, applied && !secretCreated) {
		return nil
	}

	err := r.applyPoolerMonitorAccount(ctx, control, cluster, secret, password, matches, applied)
	r.markMonitorChecked(cluster.UID, err != nil)
	return err
}

// applyPoolerMonitorAccount checks the account on the primary, creates or
// re-passwords it when needed, and records the result on the Secret.
func (r *PoolerReconciler) applyPoolerMonitorAccount(
	ctx context.Context, control PoolerControlClient, cluster *mysqlv1alpha1.Cluster,
	secret *corev1.Secret, password string, matches, applied bool,
) error {
	primary := cluster.Status.CurrentPrimary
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
	if exists && applied {
		return nil
	}
	if !exists || !matches {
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
		logf.FromContext(ctx).Info("Applied the pooler monitor account", "primary", primary)
	}
	// Keep a fingerprint that still matches: each new one has a fresh salt, so
	// recomputing it would rewrite the Secret on every check.
	fingerprint := secret.Annotations[poolerMonitorAppliedAnnotation]
	if !matches {
		var err error
		if fingerprint, err = newPasswordFingerprint(password); err != nil {
			return err
		}
	}
	return r.setPoolerMonitorSecretState(ctx, secret, poolerMonitorEnabled, fingerprint)
}

// setPoolerMonitorSecretState writes the enabled key and the applied
// annotation (removed when fingerprint is empty: an account replicated from a
// source cluster may hold another password, so a promotion re-applies it). It
// skips the write when nothing changes.
func (r *PoolerReconciler) setPoolerMonitorSecretState(
	ctx context.Context, secret *corev1.Secret, enabled, fingerprint string,
) error {
	current, annotated := secret.Annotations[poolerMonitorAppliedAnnotation]
	if string(secret.Data[poolerMonitorEnabledKey]) == enabled &&
		((fingerprint == "" && !annotated) || (fingerprint != "" && current == fingerprint)) {
		return nil
	}
	before := secret.DeepCopy()
	if secret.Data == nil {
		secret.Data = map[string][]byte{}
	}
	secret.Data[poolerMonitorEnabledKey] = []byte(enabled)
	if fingerprint == "" {
		delete(secret.Annotations, poolerMonitorAppliedAnnotation)
	} else {
		if secret.Annotations == nil {
			secret.Annotations = map[string]string{}
		}
		secret.Annotations[poolerMonitorAppliedAnnotation] = fingerprint
	}
	return r.Patch(ctx, secret, client.MergeFrom(before))
}

// monitorCheckDue reports whether the Cluster's monitor account should be
// checked on the primary now: not within poolerMonitorRetryInterval of a
// failed attempt, and, when it is known to be applied, not within
// poolerMonitorCheckInterval of the last check.
func (r *PoolerReconciler) monitorCheckDue(cluster types.UID, applied bool) bool {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	last, ok := r.monitorChecked[cluster]
	if !ok {
		return true
	}
	since := r.clock().Sub(last.at)
	switch {
	case last.failed:
		return since >= poolerMonitorRetryInterval
	case applied:
		return since >= poolerMonitorCheckInterval
	default:
		return true
	}
}

// markMonitorChecked records an attempt on the primary and whether it failed.
func (r *PoolerReconciler) markMonitorChecked(cluster types.UID, failed bool) {
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	if r.monitorChecked == nil {
		r.monitorChecked = map[types.UID]poolerMonitorCheck{}
	}
	r.monitorChecked[cluster] = poolerMonitorCheck{at: r.clock(), failed: failed}
}

// newPasswordFingerprint identifies a password without revealing it, as
// "pbkdf2-sha256$<salt>$<key>" with a random salt. It is only stored on the
// Secret that holds the password itself.
func newPasswordFingerprint(password string) (string, error) {
	salt := make([]byte, passwordFingerprintSaltLen)
	if _, err := rand.Read(salt); err != nil {
		return "", err
	}
	key, err := derivePasswordFingerprint(password, salt)
	if err != nil {
		return "", err
	}
	return passwordFingerprintScheme + "$" + hex.EncodeToString(salt) + "$" + hex.EncodeToString(key), nil
}

// passwordFingerprintMatches reports whether fingerprint, as made by
// newPasswordFingerprint, is one of password. A malformed or legacy
// fingerprint never matches.
func passwordFingerprintMatches(fingerprint, password string) bool {
	parts := strings.Split(fingerprint, "$")
	if len(parts) != 3 || parts[0] != passwordFingerprintScheme {
		return false
	}
	salt, err := hex.DecodeString(parts[1])
	if err != nil || len(salt) != passwordFingerprintSaltLen {
		return false
	}
	want, err := hex.DecodeString(parts[2])
	if err != nil || len(want) != passwordFingerprintKeyLen {
		return false
	}
	got, err := derivePasswordFingerprint(password, salt)
	if err != nil {
		return false
	}
	return subtle.ConstantTimeCompare(got, want) == 1
}

func derivePasswordFingerprint(password string, salt []byte) ([]byte, error) {
	return pbkdf2.Key(sha256.New, password, salt, passwordFingerprintIterations, passwordFingerprintKeyLen)
}
