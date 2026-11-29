//go:build e2e
// +build e2e

package e2e

import (
	"fmt"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
)

// Pooler routing around replicas that must not serve reads (fenced, or behind
// maxReadyLag), and the Pooler's own lifecycle: pause, scale, delete. The
// Cluster sets maxReadyLag so the lag spec can drive a replica out of
// readiness with the same SOURCE_DELAY technique as readiness_lag_gate_test.go.
var _ = Describe("Pooler lifecycle", Ordered, Label("feature"), func() {
	const (
		instances   = 3
		maxReadyLag = "15s"
		delay       = 45
	)
	e := newPoolerEnv(mysqlPoolerFlavor, "pll")

	BeforeAll(func() {
		e.setUp(func(name string, n int) string {
			return readinessLagGateClusterManifest(name, "mysql", instanceImage, n, maxReadyLag)
		}, instances, 2, true)
	})
	AfterEach(e.dumpOnFailure)

	// expectReadOnlyPortAvoids samples port 3307 until no sample reaches
	// instance (the pods may still be applying the new routing), then requires
	// 20 consecutive samples to avoid it and the primary.
	expectReadOnlyPortAvoids := func(instance string) {
		GinkgoHelper()
		primary := clusterPrimary(e.cluster)
		Eventually(func(g Gomega) {
			for range 10 {
				out, err := e.via(e.user, e.password, 3307, "SELECT @@hostname;")
				g.Expect(err).NotTo(HaveOccurred(), out)
				g.Expect(out).NotTo(Equal(instance))
			}
		}, e2eTimeout(2*time.Minute), 3*time.Second).Should(Succeed())
		for i := range 20 {
			out, err := e.via(e.user, e.password, 3307, "SELECT @@hostname;")
			Expect(err).NotTo(HaveOccurred(), "sample %d: %s", i, out)
			Expect(out).NotTo(Or(Equal(instance), Equal(primary)), "sample %d", i)
		}
	}

	// expectReplicaState waits for instance to hold state in both reader
	// hostgroups of the routing table.
	expectReplicaState := func(instance, state string, timeout time.Duration) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			g.Expect(e.serverState(g, mysqlv1alpha1.PoolerHostgroupReplica, instance)).To(Equal(state), "replica hostgroup")
			g.Expect(e.serverState(g, mysqlv1alpha1.PoolerHostgroupSplitReader, instance)).To(Equal(state), "splitReader hostgroup")
		}, e2eTimeout(timeout), 3*time.Second).Should(Succeed())
	}

	// expectReadOnlyPortReaches samples port 3307 until instance answers.
	expectReadOnlyPortReaches := func(instance string) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			seen := false
			for range 10 {
				out, err := e.via(e.user, e.password, 3307, "SELECT @@hostname;")
				g.Expect(err).NotTo(HaveOccurred(), out)
				seen = seen || out == instance
			}
			g.Expect(seen).To(BeTrue(), "%s never answered on 3307", instance)
		}, e2eTimeout(2*time.Minute), 3*time.Second).Should(Succeed())
	}

	It("takes a fenced replica offline and restores it when unfenced", func() {
		primary := clusterPrimary(e.cluster)
		victim := otherInstance(e.cluster, instances, primary)
		expectReplicaState(victim, mysqlv1alpha1.PoolerServerOnline, 2*time.Minute)

		By("fencing replica " + victim)
		_, err := kubectl("annotate", "pod", victim, "-n", testNamespace, fencingAnnotation+"=true", "--overwrite")
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(func() {
			_, _ = kubectl("annotate", "pod", victim, "-n", testNamespace, fencingAnnotation+"-")
		})
		Eventually(func(g Gomega) {
			fenced, err := clusterField(e.cluster, "{.status.fencedInstances[*]}")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(strings.Fields(fenced)).To(ContainElement(victim))
		}, e2eTimeout(4*time.Minute), 5*time.Second).Should(Succeed())
		expectReplicaState(victim, mysqlv1alpha1.PoolerServerOfflineHard, 2*time.Minute)
		expectReadOnlyPortAvoids(victim)

		By("unfencing " + victim)
		_, err = kubectl("annotate", "pod", victim, "-n", testNamespace, fencingAnnotation+"-")
		Expect(err).NotTo(HaveOccurred())
		// Unfencing restarts the instance's mysqld (see terminalStateGrace).
		expectReplicaState(victim, mysqlv1alpha1.PoolerServerOnline, 8*time.Minute)
		expectReadOnlyPortReaches(victim)
		expectClusterReady(e.cluster, instances, 15*time.Minute)
		e.expectHealthy()
	})

	It("drains a replica that falls behind maxReadyLag and restores it once caught up", func() {
		primary := clusterPrimary(e.cluster)
		replica := otherInstance(e.cluster, instances, primary)
		delaySQL := func(seconds int) string {
			return fmt.Sprintf("STOP REPLICA; CHANGE REPLICATION SOURCE TO SOURCE_DELAY=%d; START REPLICA;", seconds)
		}
		expectReplicaState(replica, mysqlv1alpha1.PoolerServerOnline, 2*time.Minute)

		By(fmt.Sprintf("delaying %s's applier by %ds", replica, delay))
		DeferCleanup(func() { _, _ = mysqlExec(replica, "root", rootPassword(e.cluster), "", delaySQL(0)) })
		_, err := mysqlExec(replica, "root", rootPassword(e.cluster), "", delaySQL(delay))
		Expect(err).NotTo(HaveOccurred())
		Eventually(func(g Gomega) {
			lag, err := instanceLagMillis(e.cluster, replica)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(lag).To(BeNumerically(">", 15000))
		}, e2eTimeout(5*time.Minute), 5*time.Second).Should(Succeed())

		// The lagging replica fails readiness, which drains it (OFFLINE_SOFT)
		// rather than killing its connections.
		expectReplicaState(replica, mysqlv1alpha1.PoolerServerOfflineSoft, 2*time.Minute)
		expectReadOnlyPortAvoids(replica)

		By("lifting the delay")
		_, err = mysqlExec(replica, "root", rootPassword(e.cluster), "", delaySQL(0))
		Expect(err).NotTo(HaveOccurred())
		expectReplicaState(replica, mysqlv1alpha1.PoolerServerOnline, 10*time.Minute)
		expectReadOnlyPortReaches(replica)
		expectClusterReady(e.cluster, instances, 10*time.Minute)
		e.expectHealthy()
	})

	It("refuses new connections while paused and serves again when resumed", func() {
		By("pausing the Pooler")
		e.patch(`{"paused":true}`)
		DeferCleanup(func() { e.patch(`{"paused":false}`) })
		Eventually(func() error {
			_, err := e.via(e.user, e.password, 3306, "SELECT 1;")
			return err
		}, e2eTimeout(60*time.Second), 2*time.Second).Should(HaveOccurred())
		Consistently(func() error {
			_, err := e.via(e.user, e.password, 3306, "SELECT 1;")
			return err
		}, 15*time.Second, 3*time.Second).Should(HaveOccurred())

		By("resuming it")
		e.patch(`{"paused":false}`)
		Eventually(func(g Gomega) {
			out, err := e.via(e.user, e.password, 3306, "SELECT 1;")
			g.Expect(err).NotTo(HaveOccurred(), out)
			g.Expect(out).To(Equal("1"))
		}, e2eTimeout(2*time.Minute), 3*time.Second).Should(Succeed())
		e.expectHealthy()
	})

	It("scales through the scale subresource and keeps a PDB only above one pod", func() {
		scale := func(n int) {
			GinkgoHelper()
			_, err := kubectl("scale", "pooler/"+e.pooler, "-n", testNamespace, fmt.Sprintf("--replicas=%d", n))
			Expect(err).NotTo(HaveOccurred())
		}
		pdb := func() string {
			out, _ := kubectl("get", "pdb", e.pooler, "-n", testNamespace, "--ignore-not-found", "-o", "name")
			return strings.TrimSpace(out)
		}

		By("scaling to 3 pods")
		scale(3)
		e.expectReadyInstances(3)
		e.expectHealthy()
		Expect(pdb()).NotTo(BeEmpty(), "a Pooler with several pods must have a PDB")

		By("scaling to 1 pod")
		scale(1)
		e.expectReadyInstances(1)
		e.expectHealthy()
		Eventually(pdb, e2eTimeout(2*time.Minute), 3*time.Second).Should(BeEmpty(),
			"a single-pod Pooler must not keep a PDB that blocks drains")
		out, err := e.via(e.user, e.password, 3306, "SELECT 1;")
		Expect(err).NotTo(HaveOccurred(), out)
	})

	It("removes everything it owns on deletion and leaves the Cluster serving", func() {
		owned := []string{
			"deployment/" + e.pooler,
			"service/" + e.pooler,
			"secret/" + e.pooler + "-admin",
			// cert-manager writes these; the operator adds the Pooler as an
			// owner so the client credential does not outlive it.
			"secret/" + e.pooler + "-client",
			"secret/" + e.pooler + "-server",
			"certificate.cert-manager.io/" + e.pooler + "-client",
			"certificate.cert-manager.io/" + e.pooler + "-server",
			"serviceaccount/" + e.pooler,
			"role.rbac.authorization.k8s.io/" + e.pooler,
			"rolebinding.rbac.authorization.k8s.io/" + e.pooler,
		}
		for _, o := range owned {
			out, err := kubectl("get", o, "-n", testNamespace, "-o", "name")
			Expect(err).NotTo(HaveOccurred(), "%s should exist before the deletion: %s", o, out)
		}

		By("deleting the Pooler")
		_, err := kubectl("delete", "pooler", e.pooler, "-n", testNamespace,
			"--timeout="+e2eTimeout(2*time.Minute).String())
		Expect(err).NotTo(HaveOccurred())

		By("waiting for garbage collection of its resources and pods")
		Eventually(func(g Gomega) {
			for _, o := range owned {
				out, err := kubectl("get", o, "-n", testNamespace, "--ignore-not-found", "-o", "name")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(strings.TrimSpace(out)).To(BeEmpty(), "%s survived the Pooler", o)
			}
			g.Expect(e.pods()).To(BeEmpty())
		}, e2eTimeout(3*time.Minute), 5*time.Second).Should(Succeed())

		By("reaching the primary directly through the rw Service")
		primary := clusterPrimary(e.cluster)
		Eventually(func(g Gomega) {
			out, err := e.queryAt(e.cluster+"-rw", 3306, e.user, e.password, true, "SELECT @@hostname;")
			g.Expect(err).NotTo(HaveOccurred(), out)
			g.Expect(out).To(Equal(primary))
		}, e2eTimeout(time.Minute), 3*time.Second).Should(Succeed())
		expectClusterReady(e.cluster, instances, 5*time.Minute)
	})
})
