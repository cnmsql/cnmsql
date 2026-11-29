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

// Package cmd implements the kubectl-cnmsql command tree.
package cmd

import (
	"context"

	"github.com/spf13/cobra"
	"k8s.io/cli-runtime/pkg/genericclioptions"

	"github.com/cnmsql/cnmsql/cmd/kubectl-cnmsql/plugin"
)

// configFlags carries the shared kubectl-style connection flags
// (--kubeconfig, --context, -n/--namespace, ...).
var configFlags = genericclioptions.NewConfigFlags(true)

// NewRootCommand builds the top-level `kubectl cnmsql` command.
func NewRootCommand() *cobra.Command {
	root := &cobra.Command{
		Use:   "cnmsql",
		Short: "Manage and inspect cnmsql clusters",
		Long: "kubectl cnmsql is a kubectl plugin for managing " +
			"cnmsql clusters.\n\n" +
			"Most commands accept an optional CLUSTER argument that defaults to the " +
			"sole cluster in the current namespace. Run a subcommand with --help " +
			"for details and examples.",
		Example: `  # Show cluster status
  kubectl cnmsql status

  # Promote a replica to primary
  kubectl cnmsql promote cluster-sample cluster-sample-2

  # Stream logs from all instances
  kubectl cnmsql logs cluster -f cluster-sample`,
		SilenceUsage:  true,
		SilenceErrors: true,
		PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
			plugin.ConfigureColor(cmd)
			return nil
		},
	}

	configFlags.AddFlags(root.PersistentFlags())
	plugin.AddColorControlFlag(root)

	for _, g := range commandGroups {
		root.AddGroup(&g)
	}

	clusterCmds := []*cobra.Command{
		newStatusCommand(),
		newGroupCommand(),
		newFenceCommand(),
		newPromoteCommand(),
		newRestartCommand(),
		newRestartInPlaceCommand(),
		newReinitCommand(),
		newReloadCommand(),
		newBackupCommand(),
		newRestoreCommand(),
		newMaintenanceCommand(),
		newDestroyCommand(),
		newPoolerCommand(),
	}
	for _, c := range clusterCmds {
		c.GroupID = groupCluster
	}

	dbCmds := []*cobra.Command{
		newUserCommand(),
		newDatabaseCommand(),
		newDatabaseUserCommand(),
		newShellCommand(),
	}
	for _, c := range dbCmds {
		c.GroupID = groupDatabase
	}

	troubleshootingCmds := []*cobra.Command{
		newLogsCommand(),
		newMetricsCommand(),
		newReportCommand(),
		newBenchCommand(),
	}
	for _, c := range troubleshootingCmds {
		c.GroupID = groupTroubleshooting
	}

	miscCmds := []*cobra.Command{
		newVersionCommand(),
		newCertificateCommand(),
	}
	for _, c := range miscCmds {
		c.GroupID = groupMisc
	}

	allCmds := make([]*cobra.Command, 0, len(clusterCmds)+len(dbCmds)+len(troubleshootingCmds)+len(miscCmds))
	allCmds = append(allCmds, clusterCmds...)
	allCmds = append(allCmds, dbCmds...)
	allCmds = append(allCmds, troubleshootingCmds...)
	allCmds = append(allCmds, miscCmds...)
	root.AddCommand(allCmds...)
	return root
}

// newEnv resolves the shared client environment from the persistent flags.
// It is a variable so command behavior can be unit-tested with fake clients.
var newEnv = func() (*plugin.Env, error) {
	return plugin.NewEnv(configFlags)
}

// rootClient runs the database client as root on an instance. It is a
// variable so tests can capture the session instead of opening an exec stream.
var rootClient = func(ctx context.Context, env *plugin.Env, opts plugin.RootClientOptions) error {
	return env.RootClient(ctx, opts)
}

// firstArg returns the first positional argument, or "" if none was given. It
// lets commands treat a leading CLUSTER argument as optional (defaulting to the
// sole cluster in the namespace via plugin.ResolveCluster).
func firstArg(args []string) string {
	if len(args) > 0 {
		return args[0]
	}
	return ""
}
