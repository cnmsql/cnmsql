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
	"context"
	"fmt"

	admissionv1 "k8s.io/api/admission/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
)

var poolerlog = logf.Log.WithName("pooler-validator")

// +kubebuilder:webhook:path=/validate-mysql-cnmsql-io-v1alpha1-pooler,mutating=false,failurePolicy=fail,sideEffects=None,admissionReviewVersions=v1,groups=mysql.cnmsql.co,resources=poolers,verbs=create;update,versions=v1alpha1,name=vpooler-v1alpha1.cnmsql.co

// SetupPoolerWebhookWithManager registers the validating webhook for Pooler
// create/update.
func SetupPoolerWebhookWithManager(mgr ctrl.Manager) error {
	mgr.GetWebhookServer().Register(
		"/validate-mysql-cnmsql-io-v1alpha1-pooler",
		&admission.Webhook{
			Handler: &PoolerValidator{
				Decoder: admission.NewDecoder(mgr.GetScheme()),
				Client:  mgr.GetClient(),
			},
		},
	)
	return nil
}

// PoolerValidator validates Pooler create/update: the spec rules, the
// immutability of spec.cluster, and the checks that depend on the referenced
// Cluster.
type PoolerValidator struct {
	Decoder admission.Decoder
	Client  client.Reader
}

// Handle implements admission.Handler.
func (v *PoolerValidator) Handle(ctx context.Context, req admission.Request) admission.Response {
	pooler := &mysqlv1alpha1.Pooler{}
	if err := v.Decoder.Decode(req, pooler); err != nil {
		return admission.Errored(400, fmt.Errorf("could not decode Pooler object: %w", err))
	}
	pooler.SetDefaults()

	var errs field.ErrorList
	if req.Operation == admissionv1.Update && len(req.OldObject.Raw) > 0 {
		old := &mysqlv1alpha1.Pooler{}
		if err := v.Decoder.DecodeRaw(req.OldObject, old); err != nil {
			return admission.Errored(400, fmt.Errorf("could not decode old Pooler object: %w", err))
		}
		old.SetDefaults()
		errs = pooler.ValidateUpdate(old)
	} else {
		errs = pooler.Validate()
	}

	// Cluster-dependent checks. A Pooler may be created before its Cluster;
	// the controller reports a missing Cluster, so admit it here.
	if len(errs) == 0 {
		cluster := &mysqlv1alpha1.Cluster{}
		err := v.Client.Get(ctx, types.NamespacedName{Namespace: pooler.Namespace, Name: pooler.Spec.Cluster.Name}, cluster)
		switch {
		case apierrors.IsNotFound(err):
		case err != nil:
			return admission.Errored(500, fmt.Errorf("looking up cluster %q: %w", pooler.Spec.Cluster.Name, err))
		default:
			errs = append(errs, validatePoolerAgainstCluster(pooler, cluster)...)
		}
	}

	if len(errs) > 0 {
		poolerlog.V(1).Info("Rejecting Pooler", "pooler", req.Name, "errors", errs.ToAggregate().Error())
		return admission.Denied(errs.ToAggregate().Error())
	}
	return admission.Allowed("")
}

// validatePoolerAgainstCluster checks what depends on the Cluster's TLS setup.
func validatePoolerAgainstCluster(pooler *mysqlv1alpha1.Pooler, cluster *mysqlv1alpha1.Cluster) field.ErrorList {
	var errs field.ErrorList
	certs := pooler.Spec.Certificates
	clientMissing := certs == nil || certs.ClientTLSSecret == ""
	serverMissing := certs == nil || certs.ServerTLSSecret == ""
	clientPath := field.NewPath("spec", "certificates", "clientTLSSecret")

	// The operator only runs a CA Issuer for a Cluster it issues certificates
	// for; without one it cannot sign either of the pooler's certificates.
	if !cluster.OperatorIssuesCertificates() {
		if clientMissing {
			errs = append(errs, field.Required(clientPath,
				"required because the operator issues no certificates for the Cluster and cannot sign the pooler client certificate",
			))
		}
		if serverMissing {
			errs = append(errs, field.Required(
				field.NewPath("spec", "certificates", "serverTLSSecret"),
				"required because the operator issues no certificates for the Cluster and cannot sign the pooler server certificate",
			))
		}
		return errs
	}

	// The instances verify client certificates against the Cluster's client
	// CA when it names one; the operator's CA Issuer signs with the server CA,
	// so a certificate it issued would be rejected.
	if caSecret := clusterClientCASecret(cluster); caSecret != "" && clientMissing {
		errs = append(errs, field.Required(clientPath, fmt.Sprintf(
			"required because the Cluster sets spec.certificates.clientCASecret: the certificate must chain to the client CA in Secret %q and have CN cnmsql-pooler",
			caSecret,
		)))
	}
	return errs
}

// clusterClientCASecret returns the Cluster's user-supplied client CA Secret,
// or "" when it uses the server CA for client certificates.
func clusterClientCASecret(cluster *mysqlv1alpha1.Cluster) string {
	if cluster.Spec.Certificates == nil {
		return ""
	}
	return cluster.Spec.Certificates.ClientCASecret
}
