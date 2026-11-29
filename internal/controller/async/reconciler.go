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

package async

import (
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/cnmsql/cnmsql/internal/controller/topology"
)

var _ topology.Reconciler = (*Reconciler)(nil)

// Reconciler owns async and semi-sync topology-specific reconciliation.
type Reconciler struct {
	client          client.Client
	scheme          *runtime.Scheme
	semiSyncControl topology.SemiSyncControl
	recorder        record.EventRecorder
	operatorHash    string
	// apiReader reads past the cache where a stale Cluster would drive a
	// destructive decision (see confirmFailoverDecision). Nil falls back to
	// client.
	apiReader client.Reader
}

// NewReconciler creates an async topology reconciler.
func NewReconciler(
	kubeClient client.Client,
	scheme *runtime.Scheme,
	semiSyncControl topology.SemiSyncControl,
	recorder record.EventRecorder,
	operatorHash string,
) *Reconciler {
	return &Reconciler{
		client:          kubeClient,
		scheme:          scheme,
		semiSyncControl: semiSyncControl,
		recorder:        recorder,
		operatorHash:    operatorHash,
	}
}

// WithAPIReader sets the uncached reader the failover path confirms its
// decision with.
func (r *Reconciler) WithAPIReader(reader client.Reader) *Reconciler {
	r.apiReader = reader
	return r
}
