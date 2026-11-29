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
)

// These specs exercise the Pooler end to end: a ProxySQL fleet in front of a
// three-instance Cluster. Accounts are proxied from the primary's mysql.user,
// the read-only port never reaches the primary, the read/write split sends plain
// SELECTs to replicas, and a planned switchover is followed by the writer
// hostgroup with only a short client-visible gap. Clients must use TLS
// (design/046-pooler.md section 5), so every client call passes
// --ssl-mode=REQUIRED.
var _ = Describe("Pooler", Ordered, Label("feature"), func() {
	const (
		cluster   = "pl"
		pooler    = "pl-pool"
		client    = "pl-client"
		userCR    = "tenant"
		userPass  = "tenant-secret"
		userSec   = "tenant-pw"
		sqlUser   = "sqlacct"
		sqlPass   = "sqlacct-secret"
		loopTable = "app.pw_loop"
	)

	var ns, prevNS string

	// via runs a statement through the pooler Service as user on the given port.
	via := func(user, password string, port int, sql string) (string, error) {
		out, err := kubectl("exec", client, "-n", testNamespace, "--",
			"env", "MYSQL_PWD="+password, "mysql",
			"-h", pooler, "-P", strconv.Itoa(port), "-u"+user,
			"--ssl-mode=REQUIRED", "--connect-timeout=5", "-N", "-e", sql)
		return strings.TrimSpace(lastLine(out)), err
	}

	poolerCondition := func(condType string) string {
		out, err := kubectl("get", "pooler", pooler, "-n", testNamespace, "-o",
			fmt.Sprintf(`jsonpath={.status.conditions[?(@.type=="%s")].status}`, condType))
		if err != nil {
			return ""
		}
		return strings.TrimSpace(out)
	}

	expectPoolerHealthy := func() {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			g.Expect(poolerCondition("RoutingApplied")).To(Equal("True"), "RoutingApplied")
			g.Expect(poolerCondition("Ready")).To(Equal("True"), "Ready")
		}, e2eTimeout(3*time.Minute), 5*time.Second).Should(Succeed())
	}

	writerInstance := func() string {
		out, err := kubectl("get", "pooler", pooler, "-n", testNamespace, "-o",
			`jsonpath={.status.servers[?(@.hostgroup=="writer")].instance}`)
		if err != nil {
			return ""
		}
		return strings.TrimSpace(out)
	}

	BeforeAll(func() {
		prevNS = testNamespace
		ns = createTestNamespace("pooler")
		DeferCleanup(func() { deleteTestNamespace(ns, prevNS) })

		By("creating a three-instance cluster")
		applyManifest(cluster, basicClusterManifest(cluster, 3))
		expectClusterReady(cluster, 3, 25*time.Minute)

		By("creating the Pooler with read/write split enabled")
		applyManifest(pooler, poolerManifest(pooler, cluster, true, true))
		Eventually(func(g Gomega) {
			ready, err := kubectl("get", "pooler", pooler, "-n", testNamespace,
				"-o", "jsonpath={.status.readyInstances}")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(strings.TrimSpace(ready)).To(Equal("2"))
		}, e2eTimeout(5*time.Minute), 5*time.Second).Should(Succeed())
		expectPoolerHealthy()

		By("starting a client pod with the mysql client")
		_, err := kubectl("run", client, "-n", testNamespace, "--restart=Never",
			"--image="+instanceImage, "--image-pull-policy=IfNotPresent",
			"--command", "--", "sleep", "7200")
		Expect(err).NotTo(HaveOccurred())
		_, err = kubectl("wait", "pod/"+client, "-n", testNamespace,
			"--for=condition=Ready", "--timeout="+e2eTimeout(3*time.Minute).String())
		Expect(err).NotTo(HaveOccurred())

		By("creating the loop table and the DatabaseUser")
		primary := clusterPrimary(cluster)
		rootPass := secretPassword(cluster + "-root")
		_, err = mysqlExec(primary, "root", rootPass, "", fmt.Sprintf(
			"CREATE TABLE IF NOT EXISTS %s (id BIGINT AUTO_INCREMENT PRIMARY KEY, "+
				"host VARCHAR(64), ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP);", loopTable))
		Expect(err).NotTo(HaveOccurred())
		applyManifest(userSec, passwordSecretManifest(userSec, userPass))
		applyManifest(userCR, databaseUserCustomManifest(userCR, cluster, "", userSec, "delete",
			`    - privileges: ["SELECT", "INSERT"]
      "on": "app.*"`))
	})

	It("proxies a DatabaseUser to the primary on the main port", func() {
		primary := clusterPrimary(cluster)
		Eventually(func(g Gomega) {
			out, err := via(userCR, userPass, 3306, "SELECT @@hostname FOR UPDATE;")
			g.Expect(err).NotTo(HaveOccurred(), out)
			g.Expect(out).To(Equal(primary))
		}, e2eTimeout(60*time.Second), 3*time.Second).Should(Succeed())
		expectPoolerHealthy()
	})

	It("proxies an account created by SQL and reports non-wildcard hosts as skipped", func() {
		primary := clusterPrimary(cluster)
		rootPass := secretPassword(cluster + "-root")
		_, err := mysqlExec(primary, "root", rootPass, "", fmt.Sprintf(
			"CREATE USER '%[1]s'@'%%' IDENTIFIED BY '%[2]s'; "+
				"CREATE USER '%[1]s'@'10.%%' IDENTIFIED BY '%[2]s'; "+
				"GRANT SELECT ON app.* TO '%[1]s'@'%%'; "+
				"GRANT SELECT ON app.* TO '%[1]s'@'10.%%';", sqlUser, sqlPass))
		Expect(err).NotTo(HaveOccurred())

		Eventually(func(g Gomega) {
			out, err := via(sqlUser, sqlPass, 3306, "SELECT 1;")
			g.Expect(err).NotTo(HaveOccurred(), out)
			g.Expect(out).To(Equal("1"))
		}, e2eTimeout(45*time.Second), 3*time.Second).Should(Succeed())

		Eventually(func(g Gomega) {
			out, err := kubectl("get", "pooler", pooler, "-n", testNamespace, "-o",
				`jsonpath={range .status.skippedUsers[*]}{.name}@{.host}={.reason}{"\n"}{end}`)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(out).To(ContainSubstring(sqlUser + "@10.%=HostNotWildcard"))
			g.Expect(out).NotTo(ContainSubstring(sqlUser + "@%="))
		}, e2eTimeout(2*time.Minute), 5*time.Second).Should(Succeed())
		expectPoolerHealthy()
	})

	It("keeps the read-only port off the primary and splits reads on the main port", func() {
		primary := clusterPrimary(cluster)

		By("sampling the read-only port")
		Eventually(func(g Gomega) {
			out, err := via(userCR, userPass, 3307, "SELECT @@hostname;")
			g.Expect(err).NotTo(HaveOccurred(), out)
			g.Expect(out).NotTo(BeEmpty())
		}, e2eTimeout(60*time.Second), 3*time.Second).Should(Succeed())
		for i := range 20 {
			out, err := via(userCR, userPass, 3307, "SELECT @@hostname;")
			Expect(err).NotTo(HaveOccurred(), "sample %d: %s", i, out)
			Expect(out).NotTo(Equal(primary), "sample %d reached the primary via 3307", i)
		}

		By("sending plain SELECTs on the main port to replicas")
		for i := range 20 {
			out, err := via(userCR, userPass, 3306, "SELECT @@hostname;")
			Expect(err).NotTo(HaveOccurred(), "sample %d: %s", i, out)
			Expect(out).NotTo(Equal(primary), "plain SELECT %d reached the primary", i)
		}

		By("keeping locking reads on the primary")
		out, err := via(userCR, userPass, 3306, "SELECT @@hostname FOR UPDATE;")
		Expect(err).NotTo(HaveOccurred(), out)
		Expect(out).To(Equal(primary))
		expectPoolerHealthy()
	})

	It("follows a switchover with a short write gap", func() {
		// The longest tolerated gap between two successful writes is the
		// 10 s design target plus 3 s of slack: one --connect-timeout (3 s)
		// that an attempt started just before recovery may burn, and the
		// 200 ms loop interval. e2eTimeout does not scale this bound on
		// purpose; CI slowness is absorbed by the Eventually waits around it.
		const maxGap = 13 * time.Second

		oldPrimary := clusterPrimary(cluster)
		target := ""
		for i := 1; i <= 3; i++ {
			if name := fmt.Sprintf("%s-%d", cluster, i); name != oldPrimary {
				target = name
				break
			}
		}
		Expect(target).NotTo(BeEmpty())

		By("starting a write loop through the main port")
		loop := fmt.Sprintf(`rm -f /tmp/stop /tmp/loop.log /tmp/loop.done
cat > /tmp/loop.sh <<'LOOP'
while [ ! -f /tmp/stop ]; do
  if mysql -h %s -P3306 -u%s --ssl-mode=REQUIRED --connect-timeout=3 -N \
      -e "INSERT INTO %s (host) VALUES (@@hostname)" >/dev/null 2>&1; then
    echo "$(date +%%s%%3N) ok" >> /tmp/loop.log
  else
    echo "$(date +%%s%%3N) err" >> /tmp/loop.log
  fi
  sleep 0.2
done
touch /tmp/loop.done
LOOP
MYSQL_PWD=%s setsid bash /tmp/loop.sh </dev/null >/dev/null 2>&1 &`, pooler, userCR, loopTable, userPass)
		_, err := kubectl("exec", client, "-n", testNamespace, "--", "bash", "-c", loop)
		Expect(err).NotTo(HaveOccurred())
		loopLog := func() string {
			out, _ := kubectl("exec", client, "-n", testNamespace, "--", "cat", "/tmp/loop.log")
			return out
		}
		Eventually(func() string {
			out, _ := kubectl("exec", client, "-n", testNamespace, "--", "sh", "-c",
				"grep -c ' ok$' /tmp/loop.log || true")
			return strings.TrimSpace(out)
		}, e2eTimeout(60*time.Second), 2*time.Second).ShouldNot(Or(Equal("0"), BeEmpty()),
			func() string { return "loop log:\n" + loopLog() })

		By("switching over to " + target)
		requestSwitchoverIn(testNamespace, cluster, target)
		Eventually(func() string {
			out, _ := clusterField(cluster, "{.status.currentPrimary}")
			return strings.TrimSpace(out)
		}, e2eTimeout(5*time.Minute), 3*time.Second).Should(Equal(target))
		expectClusterReady(cluster, 3, 10*time.Minute)

		By("waiting for the pooler to route writes to the new primary")
		Eventually(writerInstance, e2eTimeout(2*time.Minute), 3*time.Second).Should(Equal(target))
		Eventually(func(g Gomega) {
			out, err := via(userCR, userPass, 3306, "SELECT @@hostname FOR UPDATE;")
			g.Expect(err).NotTo(HaveOccurred(), out)
			g.Expect(out).To(Equal(target))
		}, e2eTimeout(2*time.Minute), 3*time.Second).Should(Succeed())

		By("stopping the loop and measuring the longest write gap")
		_, err = kubectl("exec", client, "-n", testNamespace, "--", "touch", "/tmp/stop")
		Expect(err).NotTo(HaveOccurred())
		Eventually(func() error {
			_, err := kubectl("exec", client, "-n", testNamespace, "--", "test", "-f", "/tmp/loop.done")
			return err
		}, e2eTimeout(time.Minute), time.Second).Should(Succeed(), "the write loop did not exit")
		raw := loopLog()

		var last int64
		var longest time.Duration
		oks := 0
		for _, line := range strings.Split(raw, "\n") {
			f := strings.Fields(line)
			if len(f) != 2 || f[1] != "ok" {
				continue
			}
			ms, perr := strconv.ParseInt(f[0], 10, 64)
			if perr != nil {
				continue
			}
			oks++
			if last != 0 {
				if gap := time.Duration(ms-last) * time.Millisecond; gap > longest {
					longest = gap
				}
			}
			last = ms
		}
		Expect(oks).To(BeNumerically(">", 10), "the loop barely wrote; loop log:\n%s", raw)
		Expect(longest).To(BeNumerically("<", maxGap),
			"longest gap between successful writes; loop log:\n%s", raw)

		By("verifying writes landed on the new primary")
		rootPass := secretPassword(cluster + "-root")
		out, err := mysqlExec(target, "root", rootPass, "", fmt.Sprintf(
			"SELECT COUNT(*) FROM %s WHERE host = '%s';", loopTable, target))
		Expect(err).NotTo(HaveOccurred())
		n, err := strconv.Atoi(strings.TrimSpace(out))
		Expect(err).NotTo(HaveOccurred(), out)
		Expect(n).To(BeNumerically(">", 0), "no loop write was served by the new primary")
		expectPoolerHealthy()
	})

	It("removes the read-only port from the Service when readOnlyPort is false", func() {
		_, err := kubectl("patch", "pooler", pooler, "-n", testNamespace,
			"--type=merge", "-p", `{"spec":{"readOnlyPort":false}}`)
		Expect(err).NotTo(HaveOccurred())
		Eventually(func() string {
			out, _ := kubectl("get", "service", pooler, "-n", testNamespace,
				"-o", "jsonpath={.spec.ports[*].port}")
			return strings.TrimSpace(out)
		}, e2eTimeout(2*time.Minute), 3*time.Second).Should(Equal("3306"))
		expectPoolerHealthy()
	})
})

func poolerManifest(name, cluster string, split, readOnlyPort bool) string {
	return fmt.Sprintf(`apiVersion: mysql.cnmsql.co/v1alpha1
kind: Pooler
metadata:
  name: %s
  namespace: %s
spec:
  cluster:
    name: %s
  instances: 2
  imageName: %s
  readOnlyPort: %t
  readWriteSplit:
    enabled: %t
`, name, testNamespace, cluster, proxysqlImage, readOnlyPort, split)
}

// lastLine returns the last non-empty line of out, so a client warning printed
// before the result (for example a deprecation notice) does not pollute it.
func lastLine(out string) string {
	lines := strings.Split(strings.TrimSpace(out), "\n")
	return lines[len(lines)-1]
}
