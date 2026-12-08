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

// Package run implements `manager pooler run`: the PID1 supervisor of a
// ProxySQL pod.
package run

import (
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/cnmsql/cnmsql/pkg/pooler"
)

// NewCommand builds the `pooler run` command.
func NewCommand() *cobra.Command {
	var opts pooler.RunOptions

	cmd := &cobra.Command{
		Use:   "run",
		Short: "Run as PID1, supervise proxysql and apply the Pooler's routing and users",
		RunE: func(cmd *cobra.Command, _ []string) error {
			for flag, value := range map[string]string{
				"pooler-name": opts.PoolerName, "namespace": opts.Namespace,
			} {
				if value == "" {
					return fmt.Errorf("--%s is required", flag)
				}
			}
			ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGTERM, syscall.SIGINT)
			defer stop()
			ctx = logf.IntoContext(ctx, ctrl.Log.WithName("pooler"))
			return pooler.Run(ctx, opts)
		},
	}

	cmd.Flags().StringVar(&opts.PoolerName, "pooler-name", os.Getenv("POOLER_NAME"), "Name of this pod's Pooler")
	cmd.Flags().StringVar(&opts.Namespace, "namespace", os.Getenv("POOLER_NAMESPACE"), "Namespace of the Pooler")
	cmd.Flags().StringVar(&opts.ClusterName, "cluster-name", os.Getenv("CLUSTER_NAME"), "Cluster the Pooler fronts")
	cmd.Flags().StringVar(&opts.PodName, "pod-name", os.Getenv("POD_NAME"), "Name of this pod")
	cmd.Flags().StringVar(&opts.ConfigDir, "config-dir", pooler.DefaultConfigDir, "Directory proxysql.cnf is written to")
	cmd.Flags().StringVar(&opts.DataDir, "data-dir", pooler.DefaultDataDir, "ProxySQL data directory")
	cmd.Flags().StringVar(&opts.SecretsDir, "secrets-dir", pooler.DefaultSecretsDir,
		"Directory holding the mounted admin, monitor and certificate Secrets")
	cmd.Flags().DurationVar(&opts.SyncPeriod, "sync-period", 30*time.Second, "Interval of the periodic user sync")
	return cmd
}
