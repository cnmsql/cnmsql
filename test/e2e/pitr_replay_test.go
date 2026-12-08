//go:build e2e
// +build e2e

package e2e

import (
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The replay specs cover what a point-in-time replay has to survive on a real
// server: a statement larger than the default max_allowed_packet (the binlog
// tools replay a whole row-based statement as one packet), a restore Job killed
// partway through the replay (the retry runs over a data directory that already
// holds part of it), and a targetTime with a fraction of a second (binlog event
// stamps are whole seconds).
//
// Correctness is asserted by data. replay_counter is incremented once per
// transaction, so a transaction replayed twice shows as a count that is too
// high, where an INSERT would have failed on a duplicate key instead.

const (
	replayCounterTable = "replay_counter"
	replayBigTable     = "replay_big"
	replayMarksTable   = "replay_marks"
	// replayIncrements is how many single-row transactions run on each side of
	// the large statement.
	replayIncrements = 300
)

// replayBigRows is how many rows the large statement inserts, and
// replayBigStatement the statement: its row image has to exceed the flavor's
// default max_allowed_packet once base64-encoded (64 MiB on MySQL, 16 MiB on
// MariaDB).
func replayBigRows(f forkFlavor) int {
	if f.mariadb {
		return 300000
	}
	return 500000
}

func replayBigStatement(f forkFlavor) string {
	rows := replayBigRows(f)
	// The recursion limit and the row width are the only things the flavors
	// do not share.
	limit, width, fill := "cte_max_recursion_depth", 200, "y"
	if f.mariadb {
		limit, width, fill = "max_recursive_iterations", 120, "x"
	}
	return fmt.Sprintf("SET SESSION %[1]s = %[2]d; "+
		"CREATE TABLE %[3]s (id INT PRIMARY KEY, pad CHAR(%[4]d)); "+
		"INSERT INTO %[3]s WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < %[5]d) "+
		"SELECT n, REPEAT('%[6]s', %[4]d) FROM r;", limit, rows+1, replayBigTable, width, rows, fill)
}

// replayingNeedle is the restore log line that says the replay started
// streaming into the data directory.
func replayingNeedle(f forkFlavor) string {
	if f.mariadb {
		return "Replaying MariaDB binlog chunk"
	}
	return "Replaying archived binlogs into restored data"
}

// replayValue runs a single-value query as the app user.
func replayValue(g Gomega, f forkFlavor, pod, password, sql string) string {
	out, err := f.exec(pod, "app", password, "app", sql)
	g.Expect(err).NotTo(HaveOccurred(), "running %q on %s: %s", sql, pod, out)
	return parseSingleValue(out)
}

// incrementReplayCounter commits n transactions that each add one to the counter.
func incrementReplayCounter(f forkFlavor, pod, password string, n int) {
	GinkgoHelper()
	stmt := fmt.Sprintf("UPDATE %s SET n = n + 1 WHERE id = 1; ", replayCounterTable)
	out, err := f.exec(pod, "app", password, "app", strings.Repeat(stmt, n))
	Expect(err).NotTo(HaveOccurred(), "incrementing the counter on %s: %s", pod, out)
}

// expectReplayedWorkload asserts the recovered cluster holds the workload up to
// the large statement and the increments after it, each applied exactly once.
func expectReplayedWorkload(f forkFlavor, name, password string) {
	GinkgoHelper()
	primary := clusterPrimary(name)
	Eventually(func(g Gomega) {
		g.Expect(replayValue(g, f, primary, password,
			fmt.Sprintf("SELECT n FROM %s WHERE id = 1", replayCounterTable))).
			To(Equal(fmt.Sprint(2*replayIncrements)),
				"every counter increment must be replayed exactly once")
	}, e2eTimeout(3*time.Minute), 5*time.Second).Should(Succeed())
	Expect(replayValue(Default, f, primary, password,
		fmt.Sprintf("SELECT COUNT(*) FROM %s", replayBigTable))).
		To(Equal(fmt.Sprint(replayBigRows(f))), "the large statement must be replayed whole")
}

// restoreLogs returns the logs of every restore pod of a recovery cluster.
func restoreLogs(name string) string {
	out, _ := kubectl("logs", "-n", testNamespace, "-l", "mysql.cnmsql.co/bootstrap-instance="+name+"-1",
		"--all-containers", "--tail=-1", "--prefix")
	return out
}

// writeSubSecondMarks commits two transactions in the same second, "early" in
// its first half and "late" in its second half, and returns that second. The
// server paces them, so the round trips of the test do not blur the timing; a
// pair that still straddles a second boundary is written again.
func writeSubSecondMarks(f forkFlavor, pod, password string) time.Time {
	GinkgoHelper()
	const layout = "2006-01-02T15:04:05.000000"
	for attempt := range 5 {
		early, late := 2*attempt+1, 2*attempt+2
		out, err := f.exec(pod, "app", password, "app", fmt.Sprintf(
			"SET time_zone = '+00:00'; "+
				"DO SLEEP(1.1 - MICROSECOND(NOW(6)) / 1000000); "+
				"INSERT INTO %[1]s VALUES (%[2]d, 'early', SYSDATE(6)); "+
				"DO SLEEP(0.6); "+
				"INSERT INTO %[1]s VALUES (%[3]d, 'late', SYSDATE(6)); "+
				"SELECT CONCAT(label, '=', DATE_FORMAT(at, '%%Y-%%m-%%dT%%H:%%i:%%s.%%f')) FROM %[1]s "+
				"WHERE id IN (%[2]d, %[3]d) ORDER BY id;",
			replayMarksTable, early, late))
		Expect(err).NotTo(HaveOccurred(), "writing the sub-second marks on %s: %s", pod, out)

		at := map[string]time.Time{}
		for line := range strings.SplitSeq(out, "\n") {
			label, stamp, ok := strings.Cut(strings.TrimSpace(line), "=")
			if !ok {
				continue
			}
			if t, err := time.Parse(layout, stamp); err == nil {
				at[label] = t.UTC()
			}
		}
		Expect(at).To(HaveLen(2), "could not read the marks back from: %s", out)
		second := at["early"].Truncate(time.Second)
		if at["late"].Truncate(time.Second).Equal(second) &&
			at["early"].Sub(second) < 450*time.Millisecond &&
			at["late"].Sub(second) > 550*time.Millisecond {
			return second
		}
		GinkgoWriter.Printf("marks straddled a second boundary (%v / %v), writing them again\n", at["early"], at["late"])
		// Leave no "late" row a later assertion could mistake for the final pair.
		_, err = f.exec(pod, "app", password, "app",
			fmt.Sprintf("DELETE FROM %s WHERE id IN (%d, %d)", replayMarksTable, early, late))
		Expect(err).NotTo(HaveOccurred())
	}
	Fail("could not commit two transactions in the two halves of one second")
	return time.Time{}
}

func replaySpec(f forkFlavor, cluster string) {
	s := &forkSuite{f: f, cluster: cluster, instances: 1, rpoSeconds: 10}
	s.setUp()

	var through string

	It("archives a statement larger than the default max_allowed_packet", func() {
		primary := clusterPrimary(cluster)
		out, err := f.exec(primary, "app", s.password, "app", fmt.Sprintf(
			"CREATE TABLE %[1]s (id INT PRIMARY KEY, n INT NOT NULL); INSERT INTO %[1]s VALUES (1, 0); "+
				"CREATE TABLE %[2]s (id INT PRIMARY KEY, label VARCHAR(8), at DATETIME(6));",
			replayCounterTable, replayMarksTable))
		Expect(err).NotTo(HaveOccurred(), "creating the replay tables: %s", out)

		incrementReplayCounter(f, primary, s.password, replayIncrements)
		By("committing one statement the default packet limit cannot carry on replay")
		out, err = f.exec(primary, "app", s.password, "app", replayBigStatement(f))
		Expect(err).NotTo(HaveOccurred(), "committing the large statement: %s", out)
		incrementReplayCounter(f, primary, s.password, replayIncrements)

		through = f.flush(cluster, primary, s.password)
		Expect(through).NotTo(BeEmpty())
		f.covers(cluster, through, 10*time.Minute)
	})

	It("recovers through the large statement", func() {
		name := cluster + "-big"
		applyManifest(name, forkRecoveryManifest(f, name, s.backup, pitrTarget{GTID: through}))
		defer deleteCluster(name)
		expectClusterReady(name, 1, e2eTimeout(20*time.Minute))
		expectReplayedWorkload(f, name, s.password)
	})

	It("applies every transaction once when the restore is killed partway through the replay", func() {
		name := cluster + "-kill"
		applyManifest(name, forkRecoveryManifest(f, name, s.backup, pitrTarget{GTID: through}))
		defer deleteCluster(name)

		By("waiting for the replay to start streaming, then killing the restore pod")
		Eventually(func(g Gomega) {
			g.Expect(restoreLogs(name)).To(ContainSubstring(replayingNeedle(f)))
		}, e2eTimeout(15*time.Minute), time.Second).Should(Succeed())
		// The first increments apply within milliseconds and the large statement
		// takes seconds: the kill lands with part of the replay applied.
		time.Sleep(2 * time.Second)
		out, err := kubectl("delete", "pod", "-n", testNamespace, "-l", "job-name="+name+"-1-restore",
			"--force", "--grace-period=0")
		Expect(err).NotTo(HaveOccurred(), "killing the restore pod: %s", out)

		if f.mariadb {
			// mariadb-binlog cannot skip executed transactions: the retry has to
			// continue from the position the data directory reached, or find the
			// replay already complete.
			By("waiting for the retry to resume rather than replay from the anchor")
			Eventually(func(g Gomega) {
				g.Expect(restoreLogs(name)).To(Or(
					ContainSubstring("Resuming MariaDB replay past what an earlier attempt applied"),
					ContainSubstring("Point-in-time replay already completed")))
			}, e2eTimeout(15*time.Minute), 2*time.Second).Should(Succeed())
		}

		expectClusterReady(name, 1, e2eTimeout(20*time.Minute))
		expectReplayedWorkload(f, name, s.password)
	})

	It("replays nothing committed after a targetTime with a fraction of a second", func() {
		primary := clusterPrimary(cluster)
		second := writeSubSecondMarks(f, primary, s.password)
		target := second.Format("2006-01-02T15:04:05") + ".5Z"

		// The archive has to reach past the target before a recovery to it is
		// accepted.
		waitPast(second.Format(time.RFC3339))
		incrementReplayCounter(f, primary, s.password, 1)
		f.covers(cluster, f.flush(cluster, primary, s.password), 5*time.Minute)

		name := cluster + "-frac"
		By("recovering to " + target)
		applyManifest(name, forkRecoveryManifest(f, name, s.backup, pitrTarget{Time: target}))
		defer deleteCluster(name)
		expectClusterReady(name, 1, e2eTimeout(20*time.Minute))

		expectReplayedWorkload(f, name, s.password)
		Expect(replayValue(Default, f, clusterPrimary(name), s.password,
			fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE label = 'late'", replayMarksTable))).
			To(Equal("0"), "a transaction committed after %s was replayed", target)
	})
}

var _ = Describe("PITR replay: large statement, interrupted restore, sub-second target", Ordered, Label("feature", "pitr"), func() {
	replaySpec(mysqlForkFlavor, "pitr-replay")
})

var _ = Describe("MariaDB PITR replay: large statement, interrupted restore, sub-second target", Ordered, Label("feature", "mariadb", "pitr"), func() {
	replaySpec(mariadbForkFlavor, "mdb-pitr-replay")
})
