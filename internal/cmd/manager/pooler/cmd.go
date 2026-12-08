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

// Package pooler provides the `manager pooler` command tree, run in ProxySQL
// pods.
package pooler

import (
	"github.com/spf13/cobra"

	"github.com/cnmsql/cnmsql/internal/cmd/manager/pooler/prestop"
	"github.com/cnmsql/cnmsql/internal/cmd/manager/pooler/run"
)

// NewCommand builds the `pooler` parent command.
func NewCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "pooler",
		Short: "Run and drain a ProxySQL pooler pod",
	}
	cmd.AddCommand(run.NewCommand(), prestop.NewCommand())
	return cmd
}
