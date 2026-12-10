//go:build e2e
// +build e2e

package e2e

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
)

// These specs exercise the Pooler end to end: a ProxySQL fleet in front of a
// three-instance Cluster. Accounts are proxied from the primary's mysql.user,
// the read-only port never reaches the primary, the read/write split sends plain
// SELECTs to replicas, and a planned switchover, a pooler pod restart and a hard
// failover are each followed with a bounded client-visible gap. The shared
// fixture and client helpers are in pooler_helpers.go.
var _ = Describe("Pooler", Ordered, Label("feature"), func() {
	const instances = 3
	e := newPoolerEnv(mysqlPoolerFlavor, "pl")

	BeforeAll(func() { e.setUp(basicClusterManifest, instances, 2, true) })
	AfterEach(e.dumpOnFailure)

	poolerRoutingSpecs(e, instances)

	It("follows a switchover with a short write gap", func() {
		e.expectSwitchoverWithShortGap(instances)
	})

	It("keeps serving while a pooler pod is deleted and replaced", func() {
		// A connection that kube-proxy still sends to the pod being deleted
		// fails (its preStop hook runs PROXYSQL PAUSE) or, at worst, hangs
		// until `timeout 5` kills it. The tolerated gap is two such rounds back
		// to back (2 x 5.2 s) plus slack: the survivor serves every other
		// round, and the endpoint leaves the Service within a second or two.
		const maxGap = 11 * time.Second

		pods := e.pods()
		Expect(pods).To(HaveLen(2))
		victim, survivor := pods[0], pods[1]
		survivorUID, err := kubectl("get", "pod", survivor, "-n", testNamespace, "-o", "jsonpath={.metadata.uid}")
		Expect(err).NotTo(HaveOccurred())

		By("starting a read and write loop through the Service")
		loop := e.startLoop("podloop", e.insertOp(), poolerLoopOp{tag: "r", port: 3307, sql: "SELECT 1"})

		By("deleting pooler pod " + victim)
		_, err = kubectl("delete", "pod", victim, "-n", testNamespace, "--wait=false")
		Expect(err).NotTo(HaveOccurred())

		By("waiting for the Deployment to replace it")
		var replacement string
		Eventually(func(g Gomega) {
			current := e.pods()
			g.Expect(current).To(HaveLen(2))
			g.Expect(current).NotTo(ContainElement(victim))
			g.Expect(current).To(ContainElement(survivor))
			for _, p := range current {
				if p != survivor {
					replacement = p
				}
			}
			podIP(g, replacement)
		}, e2eTimeout(5*time.Minute), 3*time.Second).Should(Succeed())
		e.expectReadyInstances(2)
		e.expectHealthy()

		By("checking the surviving pod was never restarted")
		uid, err := kubectl("get", "pod", survivor, "-n", testNamespace, "-o", "jsonpath={.metadata.uid}")
		Expect(err).NotTo(HaveOccurred())
		Expect(uid).To(Equal(survivorUID))
		restarts, err := kubectl("get", "pod", survivor, "-n", testNamespace,
			"-o", "jsonpath={.status.containerStatuses[*].restartCount}")
		Expect(err).NotTo(HaveOccurred())
		for n := range strings.FieldsSeq(restarts) {
			Expect(n).To(Equal("0"), "the surviving pooler pod restarted a container")
		}

		By("logging in on the replacement pod directly")
		primary := clusterPrimary(e.cluster)
		// A pod IP skips the Service, so dial the container ports: ProxySQL
		// listens on 6033 and 6034, which the Service exposes as 3306 and 3307.
		Eventually(func(g Gomega) {
			ip := podIP(g, replacement)
			out, err := e.queryAt(ip, 6033, e.user, e.password, true, e.f.primaryProbe())
			g.Expect(err).NotTo(HaveOccurred(), out)
			g.Expect(out).To(Equal(primary))
			out, err = e.queryAt(ip, 6034, e.user, e.password, true, "SELECT @@hostname;")
			g.Expect(err).NotTo(HaveOccurred(), out)
			g.Expect(out).NotTo(Or(BeEmpty(), Equal(primary)))
		}, e2eTimeout(60*time.Second), 3*time.Second).Should(Succeed())

		By("measuring the longest gap of each loop")
		log := loop.stop()
		log.expectNoGapOver("w", maxGap)
		log.expectNoGapOver("r", maxGap)
	})

	It("follows a hard failover of the primary", func() {
		e.expectHardFailover(instances)
	})

	It("reaches a recreated replica at its new address within seconds", func() {
		// An instance keeps its Service name across a pod recreation but gets
		// a new IP. ProxySQL's default DNS cache kept the old address for up
		// to five minutes; proxysql.cnf refreshes it every second. The bound
		// covers the operator marking the instance ONLINE, one refresh and
		// ProxySQL's 10 s shun recovery, and stays well under the old 5
		// minutes, so it is not scaled by e2eTimeout.
		const maxLag = 90 * time.Second

		replica := otherInstance(e.cluster, instances, clusterPrimary(e.cluster))
		var oldIP string
		Eventually(func(g Gomega) { oldIP = podIP(g, replica) }, e2eTimeout(time.Minute), 3*time.Second).Should(Succeed())

		By("recreating replica " + replica)
		_, err := kubectl("delete", "pod", replica, "-n", testNamespace, "--wait=true", "--timeout=3m")
		Expect(err).NotTo(HaveOccurred())
		Eventually(func(g Gomega) {
			ip := podIP(g, replica)
			if ip == oldIP {
				GinkgoWriter.Printf("%s came back on its old address %s\n", replica, ip)
			}
		}, e2eTimeout(10*time.Minute), 3*time.Second).Should(Succeed())
		By("reaching it through the read-only port of every pooler pod")
		// The read-only port balances across the replicas, so each pod is
		// sampled until one query lands on the recreated one.
		reached := map[string]bool{}
		Eventually(func(g Gomega) {
			for _, pod := range e.pods() {
				if reached[pod] {
					continue
				}
				ip := podIP(g, pod)
				out, err := e.queryAt(ip, 6034, e.user, e.password, true, "SELECT @@hostname;")
				if err == nil && out == replica {
					reached[pod] = true
				}
			}
			for _, pod := range e.pods() {
				g.Expect(reached).To(HaveKey(pod), "pooler pod %s has not reached %s", pod, replica)
			}
		}, maxLag, time.Second).Should(Succeed())
		expectClusterReady(e.cluster, instances, 10*time.Minute)
		e.expectHealthy()
	})

	It("removes the read-only port from the Service when readOnlyPort is false", func() {
		e.patch(`{"readOnlyPort":false}`)
		Eventually(func() string {
			out, _ := kubectl("get", "service", e.pooler, "-n", testNamespace,
				"-o", "jsonpath={.spec.ports[*].port}")
			return strings.TrimSpace(out)
		}, e2eTimeout(2*time.Minute), 3*time.Second).Should(Equal("3306"))
		e.expectHealthy()
	})
})

// The core routing path on MariaDB: the same specs, driven through the mariadb
// client. Labelled mariadb so `hack/e2e.sh --mariadb` (and the mariadb-feature
// CI lane, which loads only MariaDB instance images) runs it.
var _ = Describe("MariaDB Pooler", Ordered, Label("feature", "mariadb"), func() {
	const instances = 3
	e := newPoolerEnv(mariadbPoolerFlavor, "mdb-pl")

	BeforeAll(func() { e.setUp(mariadbBasicClusterManifest, instances, 2, true) })
	AfterEach(e.dumpOnFailure)

	poolerRoutingSpecs(e, instances)
})

// The core routing path on Group Replication: the writer is the group PRIMARY
// (mirrored into status.currentPrimary), the SECONDARYs are the replicas, and a
// primary switch (group_replication_set_as_primary) moves the writer.
var _ = Describe("Pooler on Group Replication", Ordered, Label("feature", "heavy"), func() {
	const instances = 3
	e := newPoolerEnv(mysqlPoolerFlavor, "gr-pl")

	BeforeAll(func() { e.setUp(grClusterManifest, instances, 2, true) })
	AfterEach(e.dumpOnFailure)

	It("lists the group PRIMARY as the writer", func() {
		Eventually(func(g Gomega) {
			member, err := clusterField(e.cluster, "{.status.groupReplication.primaryMember}")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(member).NotTo(BeEmpty())
			g.Expect(e.writerInstance()).To(Equal(strings.TrimSpace(member)))
		}, e2eTimeout(2*time.Minute), 3*time.Second).Should(Succeed())
	})

	poolerRoutingSpecs(e, instances)

	It("follows a group primary switch with a short write gap", func() {
		target := e.expectSwitchoverWithShortGap(instances)
		Eventually(func(g Gomega) {
			member, err := clusterField(e.cluster, "{.status.groupReplication.primaryMember}")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(strings.TrimSpace(member)).To(Equal(target))
		}, e2eTimeout(2*time.Minute), 3*time.Second).Should(Succeed())
	})
})

// poolerRoutingSpecs registers the core routing path every topology and flavor
// shares: a DatabaseUser reaches the primary on 3306, an account created in SQL
// is proxied while a host-restricted one is reported skipped, port 3307 never
// reaches the primary, and plain SELECTs on 3306 go to replicas.
func poolerRoutingSpecs(e *poolerEnv, instances int) {
	It("proxies a DatabaseUser to the primary on the main port", func() {
		primary := clusterPrimary(e.cluster)
		Eventually(func(g Gomega) {
			out, err := e.via(e.user, e.password, 3306, e.f.primaryProbe())
			g.Expect(err).NotTo(HaveOccurred(), out)
			g.Expect(out).To(Equal(primary))
		}, e2eTimeout(60*time.Second), 3*time.Second).Should(Succeed())
		e.expectHealthy()
	})

	It("proxies an account created by SQL and reports non-wildcard hosts as skipped", func() {
		const sqlUser, sqlPass = "sqlacct", "sqlacct-secret"
		e.createAccount(sqlUser, sqlPass, "")
		e.rootExec(fmt.Sprintf("CREATE USER '%[1]s'@'10.%%' IDENTIFIED BY '%[2]s'; "+
			"GRANT SELECT ON app.* TO '%[1]s'@'10.%%';", sqlUser, sqlPass))

		// No trigger: an account created in SQL is picked up by the periodic
		// 30 s sync.
		Eventually(func(g Gomega) {
			out, err := e.via(sqlUser, sqlPass, 3306, "SELECT 1;")
			g.Expect(err).NotTo(HaveOccurred(), out)
			g.Expect(out).To(Equal("1"))
		}, e2eTimeout(45*time.Second), 3*time.Second).Should(Succeed())

		Eventually(func(g Gomega) {
			out := e.skipped()
			g.Expect(out).To(ContainSubstring(sqlUser + "@10.%=" + mysqlv1alpha1.PoolerSkipHostNotWildcard))
			g.Expect(out).NotTo(ContainSubstring(sqlUser + "@%="))
		}, e2eTimeout(2*time.Minute), 5*time.Second).Should(Succeed())
		e.expectHealthy()
	})

	It("keeps the read-only port off the primary and splits reads on the main port", func() {
		primary := clusterPrimary(e.cluster)
		Expect(instances).To(BeNumerically(">", 1), "the read-only port needs replicas")

		By("sampling the read-only port")
		Eventually(func(g Gomega) {
			out, err := e.via(e.user, e.password, 3307, "SELECT @@hostname;")
			g.Expect(err).NotTo(HaveOccurred(), out)
			g.Expect(out).NotTo(BeEmpty())
		}, e2eTimeout(60*time.Second), 3*time.Second).Should(Succeed())
		for i := range 20 {
			out, err := e.via(e.user, e.password, 3307, "SELECT @@hostname;")
			Expect(err).NotTo(HaveOccurred(), "sample %d: %s", i, out)
			Expect(out).NotTo(Equal(primary), "sample %d reached the primary via 3307", i)
		}

		By("sending plain SELECTs on the main port to replicas")
		for i := range 20 {
			out, err := e.via(e.user, e.password, 3306, "SELECT @@hostname;")
			Expect(err).NotTo(HaveOccurred(), "sample %d: %s", i, out)
			Expect(out).NotTo(Equal(primary), "plain SELECT %d reached the primary", i)
		}

		By("keeping locking reads and transactions on the primary")
		out, err := e.via(e.user, e.password, 3306, e.f.primaryProbe())
		Expect(err).NotTo(HaveOccurred(), out)
		Expect(out).To(Equal(primary))
		e.expectHealthy()
	})
}

// expectSwitchoverWithShortGap switches the primary over to another instance
// under a write loop through 3306 and asserts the pooler follows it with a
// short gap. It returns the new primary.
func (e *poolerEnv) expectSwitchoverWithShortGap(instances int) string {
	GinkgoHelper()
	// The longest tolerated gap between two successful writes is the 10 s
	// design target (mysql-connect_timeout_server_max: ProxySQL holds a query
	// while the writer hostgroup is empty) plus 3 s of slack for the 200 ms
	// loop interval, client connection setup and the one watch event routing
	// lags the operator. A round killed by `timeout 5` does not stretch the
	// gap: a held query is served as soon as the writer returns, and the next
	// round starts 200 ms after a killed one. e2eTimeout does not scale this
	// bound on purpose; CI slowness is absorbed by the Eventually waits around
	// it.
	const maxGap = 13 * time.Second

	oldPrimary := clusterPrimary(e.cluster)
	target := otherInstance(e.cluster, instances, oldPrimary)

	By("starting a write loop through the main port")
	loop := e.startLoop("swloop", e.insertOp())

	By("switching over to " + target)
	requestSwitchoverIn(testNamespace, e.cluster, target)
	Eventually(func() string {
		out, _ := clusterField(e.cluster, "{.status.currentPrimary}")
		return strings.TrimSpace(out)
	}, e2eTimeout(5*time.Minute), 3*time.Second).Should(Equal(target))
	expectClusterReady(e.cluster, instances, 10*time.Minute)

	By("waiting for the pooler to route writes to the new primary")
	Eventually(e.writerInstance, e2eTimeout(2*time.Minute), 3*time.Second).Should(Equal(target))
	Eventually(func(g Gomega) {
		out, err := e.via(e.user, e.password, 3306, e.f.primaryProbe())
		g.Expect(err).NotTo(HaveOccurred(), out)
		g.Expect(out).To(Equal(target))
	}, e2eTimeout(2*time.Minute), 3*time.Second).Should(Succeed())

	By("stopping the loop and measuring the longest write gap")
	loop.stop().expectNoGapOver("w", maxGap)

	By("verifying writes landed on the new primary")
	e.expectLoopRowsOn(target)
	e.expectHealthy()
	return target
}

// expectLoopRowsOn asserts at least one loop write was served by instance.
func (e *poolerEnv) expectLoopRowsOn(instance string) {
	GinkgoHelper()
	out, err := e.f.exec(instance, "root", rootPassword(e.cluster), "", fmt.Sprintf(
		"SELECT COUNT(*) FROM %s WHERE host = '%s';", e.loopTable, instance))
	Expect(err).NotTo(HaveOccurred())
	n, err := strconv.Atoi(strings.TrimSpace(lastLine(out)))
	Expect(err).NotTo(HaveOccurred(), out)
	Expect(n).To(BeNumerically(">", 0), "no loop write was served by %s", instance)
}

// expectHardFailover force-deletes the primary pod under a write loop through
// 3306 and asserts the pooler follows the promotion: writes resume on the new
// primary soon after the operator publishes it, the writer hostgroup moves,
// and the old primary is never again listed ONLINE as the writer, including
// while its recreated pod rejoins.
func (e *poolerEnv) expectHardFailover(instances int) {
	GinkgoHelper()
	// The failover e2e specs (failover_rejoin, stress_failover_pitr) bound the
	// promotion itself only loosely (6-8 minutes), so the pooler is held to
	// what it adds on top: once status.currentPrimary names the new primary,
	// the Pooler controller writes it to status.servers within one watch
	// event, the pods apply it within another, and a held query is served at
	// once. 30 s also covers the new primary leaving super_read_only, its
	// readiness probe, and the test's 1 s status polling. Scaled with
	// e2eTimeout because the promotion steps it covers run on a loaded node.
	resumeBound := e2eTimeout(30 * time.Second)

	expectClusterReady(e.cluster, instances, 10*time.Minute)
	oldPrimary := clusterPrimary(e.cluster)

	By("starting a write loop through the main port")
	loop := e.startLoop("failloop", e.insertOp())

	By("force-deleting primary pod " + oldPrimary)
	deleted := time.Now()
	_, err := kubectl("delete", "pod", oldPrimary, "-n", testNamespace, "--grace-period=0", "--force")
	Expect(err).NotTo(HaveOccurred())

	// The status may still carry the old primary as writer until the Pooler
	// controller sees the deletion; from then on it must never list it ONLINE
	// in the writer hostgroup again.
	By("waiting for the routing table to drop the old primary as writer")
	Eventually(func(g Gomega) {
		g.Expect(e.serverState(g, mysqlv1alpha1.PoolerHostgroupWriter, oldPrimary)).
			NotTo(Equal(mysqlv1alpha1.PoolerServerOnline))
	}, e2eTimeout(60*time.Second), 500*time.Millisecond).Should(Succeed())

	var violations []string
	sample := func() {
		servers, err := e.servers()
		if err != nil {
			return
		}
		for _, s := range servers {
			if s.Hostgroup == mysqlv1alpha1.PoolerHostgroupWriter && s.Instance == oldPrimary &&
				s.State == mysqlv1alpha1.PoolerServerOnline {
				violations = append(violations, time.Now().Format(time.RFC3339Nano))
			}
		}
	}

	By("waiting for the operator to promote a replica")
	var newPrimary string
	Eventually(func(g Gomega) {
		sample()
		out, err := clusterField(e.cluster, "{.status.currentPrimary}")
		g.Expect(err).NotTo(HaveOccurred())
		newPrimary = strings.TrimSpace(out)
		g.Expect(newPrimary).NotTo(Or(BeEmpty(), Equal(oldPrimary)))
	}, e2eTimeout(8*time.Minute), time.Second).Should(Succeed())
	promoted := time.Now()

	By("waiting for the pooler to list " + newPrimary + " as the writer and serve it")
	Eventually(func(g Gomega) {
		sample()
		g.Expect(e.writerInstance()).To(Equal(newPrimary))
	}, e2eTimeout(2*time.Minute), time.Second).Should(Succeed())
	Eventually(func(g Gomega) {
		sample()
		out, err := e.via(e.user, e.password, 3306, e.f.primaryProbe())
		g.Expect(err).NotTo(HaveOccurred(), out)
		g.Expect(out).To(Equal(newPrimary))
	}, e2eTimeout(2*time.Minute), 2*time.Second).Should(Succeed())

	By("waiting for the old primary to rejoin as a replica")
	Eventually(func(g Gomega) {
		sample()
		g.Expect(podLabel(g, oldPrimary, "mysql.cnmsql.co/role")).To(Equal("replica"))
		g.Expect(e.serverState(g, mysqlv1alpha1.PoolerHostgroupReplica, oldPrimary)).
			To(Equal(mysqlv1alpha1.PoolerServerOnline))
	}, e2eTimeout(10*time.Minute), 2*time.Second).Should(Succeed())
	expectClusterReady(e.cluster, instances, 15*time.Minute)
	sample()
	Expect(violations).To(BeEmpty(), "the old primary %s was listed ONLINE as the writer after the failover", oldPrimary)

	By("checking writes resumed soon after the promotion")
	log := loop.stop()
	// The killed container can still serve a write or two after the delete
	// returns, so the outage is the longest gap ending after the delete, not
	// the first success after it.
	resumed, longest, ok := log.longestGapEndingAfter("w", deleted)
	Expect(ok).To(BeTrue(), "no write succeeded after the failover; loop log:\n%s", log.raw)
	_, _ = fmt.Fprintf(GinkgoWriter, "failover: promotion observed %s after the delete, writes resumed %s after it, "+
		"longest write gap %s\n", promoted.Sub(deleted), resumed.Sub(deleted), longest)
	Expect(resumed.Sub(promoted)).To(BeNumerically("<", resumeBound),
		"writes resumed too long after the operator published the new primary; loop log:\n%s", log.raw)
	e.expectLoopRowsOn(newPrimary)
	e.expectHealthy()
}
