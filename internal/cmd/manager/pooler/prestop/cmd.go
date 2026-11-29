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

// Package prestop implements `manager pooler prestop`: the ProxySQL
// container's preStop hook, which stops new client connections and waits for
// the in-flight ones to drain.
package prestop

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/cnmsql/cnmsql/pkg/pooler"
)

// NewCommand builds the `pooler prestop` command. It always exits 0: a preStop
// hook must never hold up the pod's shutdown beyond its timeout.
func NewCommand() *cobra.Command {
	var (
		secretsDir string
		timeout    time.Duration
	)
	cmd := &cobra.Command{
		Use:   "prestop",
		Short: "Pause ProxySQL and wait for client connections to drain",
		RunE: func(cmd *cobra.Command, _ []string) error {
			data, err := os.ReadFile(filepath.Join(secretsDir, "admin", "password"))
			if err != nil {
				fmt.Fprintf(os.Stderr, "prestop: cannot read the admin password (%v); proceeding with shutdown\n", err)
				return nil
			}
			if err := pooler.Drain(cmd.Context(), strings.TrimSpace(string(data)), timeout); err != nil {
				fmt.Fprintf(os.Stderr, "prestop: %v; proceeding with shutdown\n", err)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&secretsDir, "secrets-dir", pooler.DefaultSecretsDir, "Directory holding the mounted Secrets")
	cmd.Flags().DurationVar(&timeout, "timeout", 45*time.Second, "Longest wait for connections to drain")
	return cmd
}
