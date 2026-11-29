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
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/cmd/kubectl-cnmsql/plugin"
)

func newPoolerCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "pooler",
		Short: "Inspect ProxySQL poolers",
	}
	cmd.AddCommand(newPoolerStatusCommand())
	return cmd
}

func newPoolerStatusCommand() *cobra.Command {
	var output string
	cmd := &cobra.Command{
		Use:   "status POOLER",
		Short: "Show the status and routing table of a pooler",
		Long: `Display a summary of a Pooler: the Cluster it fronts, whether read/write
splitting and the read-only port are enabled, ready pods, conditions, the
routing table grouped by hostgroup, and the MySQL accounts that are not proxied.`,
		Example: `  # Show the status of a pooler
  kubectl cnmsql pooler status cluster-sample-pooler

  # Output the Pooler as YAML
  kubectl cnmsql pooler status cluster-sample-pooler -o yaml`,
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: completePoolerArg,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runPoolerStatus(cmd.Context(), args[0], output)
		},
	}
	cmd.Flags().StringVarP(&output, "output", "o", "", "output format: json or yaml (default human-readable)")
	return cmd
}

func completePoolerArg(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
	if len(args) != 0 {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	env, err := newEnv()
	if err != nil {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	list := &mysqlv1alpha1.PoolerList{}
	if err := env.Client.List(cmd.Context(), list, client.InNamespace(env.Namespace)); err != nil {
		return nil, cobra.ShellCompDirectiveNoFileComp
	}
	var names []string
	for i := range list.Items {
		if strings.HasPrefix(list.Items[i].Name, toComplete) {
			names = append(names, list.Items[i].Name)
		}
	}
	return names, cobra.ShellCompDirectiveNoFileComp
}

func runPoolerStatus(ctx context.Context, name, output string) error {
	env, err := newEnv()
	if err != nil {
		return err
	}
	pooler := &mysqlv1alpha1.Pooler{}
	if err := env.Client.Get(ctx, types.NamespacedName{Namespace: env.Namespace, Name: name}, pooler); err != nil {
		return fmt.Errorf("could not get pooler %q: %w", name, err)
	}
	if output != "" {
		return plugin.PrintObject(pooler, output)
	}
	printPoolerStatus(pooler)
	return nil
}

func printPoolerStatus(p *mysqlv1alpha1.Pooler) {
	plugin.Section("Pooler")
	f := plugin.Fields{}
	f.Add("Name", p.Name)
	f.Add("Namespace", p.Namespace)
	f.Add("Cluster", p.Spec.Cluster.Name)
	f.Add("Read/write split", yesNo(p.SplitEnabled()))
	f.Add("Read-only port", yesNo(p.ReadOnlyPortEnabled()))
	ready := fmt.Sprintf("%d/%d", p.Status.ReadyInstances, p.Status.Instances)
	f.Add("Ready pods", plugin.Badge(ready, p.Status.Instances > 0 && p.Status.ReadyInstances == p.Status.Instances,
		p.Status.ReadyInstances == 0))
	f.Print()

	printPoolerConditions(p.Status.Conditions)

	plugin.Section("Routing")
	if len(p.Status.Servers) == 0 {
		_, _ = fmt.Fprintln(plugin.Out, "No servers in the routing table")
	} else {
		var rows [][]string
		for _, hg := range []string{"writer", "splitReader", "replica"} {
			for _, s := range p.Status.Servers {
				if s.Hostgroup != hg {
					continue
				}
				state := plugin.Badge(s.State, s.State == "ONLINE", s.State == "OFFLINE_HARD").String()
				rows = append(rows, []string{s.Hostgroup, s.Instance, state, strconv.Itoa(int(s.Weight))})
			}
		}
		plugin.Table([]string{"Hostgroup", "Instance", "State", "Weight"}, rows)
	}

	if len(p.Status.SkippedUsers) > 0 {
		plugin.Section("Skipped users")
		rows := make([][]string, 0, len(p.Status.SkippedUsers))
		for _, u := range p.Status.SkippedUsers {
			rows = append(rows, []string{u.Name, u.Host, u.Reason})
		}
		plugin.Table([]string{"Name", "Host", "Reason"}, rows)
	}
}

func printPoolerConditions(conds []metav1.Condition) {
	if len(conds) == 0 {
		return
	}
	rows := make([][]string, 0, len(conds))
	for _, c := range conds {
		since := ""
		if !c.LastTransitionTime.IsZero() {
			since = plugin.HumanDuration(time.Since(c.LastTransitionTime.Time))
		}
		rows = append(rows, []string{c.Type, string(c.Status), c.Reason, since, c.Message})
	}
	plugin.Section("Conditions")
	plugin.Table([]string{"Type", "Status", "Reason", "Since", "Message"}, rows)
}
