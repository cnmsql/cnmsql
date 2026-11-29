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

package admin

import (
	"context"
	"fmt"
)

// Operator-owned query rules live in this id range; rules outside it belong to
// the user and are never touched.
const (
	ruleIDMin = 100
	ruleIDMax = 199

	writerPort   = 6033
	readOnlyPort = 6034
)

// lockingReadDigest matches the locking reads that must stay on the writer
// when plain SELECTs are split to replicas.
const lockingReadDigest = "^SELECT .* (FOR (UPDATE|SHARE)|LOCK IN SHARE MODE)"

// ApplyRules rewrites the operator-owned query rules (ids 100-199) and loads
// them. split routes plain SELECTs on the writer port to the split-reader
// hostgroup, keeping locking reads on the writer. Everything on the read-only
// port goes to replicas, whether or not its Service port is exposed: ProxySQL
// always listens there, and a client reaching the pod directly must never
// fall through to the writer default hostgroup.
func (a *Applier) ApplyRules(ctx context.Context, split bool) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	tx, err := a.begin(ctx)
	if err != nil {
		return err
	}
	defer tx.rollback()

	del := fmt.Sprintf("DELETE FROM mysql_query_rules WHERE rule_id BETWEEN %d AND %d", ruleIDMin, ruleIDMax)
	if err := tx.exec(ctx, del); err != nil {
		return err
	}
	const ins = "INSERT INTO mysql_query_rules " +
		"(rule_id, active, proxy_port, match_digest, destination_hostgroup, apply) VALUES (?, 1, ?, ?, ?, 1)"
	if split {
		if err := tx.exec(ctx, ins, 100, writerPort, lockingReadDigest, hostgroupWriter); err != nil {
			return err
		}
		if err := tx.exec(ctx, ins, 101, writerPort, "^SELECT", hostgroupSplitReader); err != nil {
			return err
		}
	}
	q := fmt.Sprintf("INSERT INTO mysql_query_rules "+
		"(rule_id, active, proxy_port, destination_hostgroup, apply) VALUES (110, 1, %d, %d, 1)",
		readOnlyPort, hostgroupReplica)
	if err := tx.exec(ctx, q); err != nil {
		return err
	}
	if err := tx.commit(ctx); err != nil {
		return err
	}
	return a.load(ctx, "QUERY RULES")
}
