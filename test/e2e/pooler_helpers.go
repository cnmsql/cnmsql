//go:build e2e
// +build e2e

package e2e

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
)

// Shared building blocks for the Pooler specs (design/046-pooler.md). Each
// Describe stands up one Cluster, one Pooler in front of it, a client Pod that
// carries the engine's command-line client, and a DatabaseUser the specs log in
// as. Every client call goes through `timeout 5` so a connection ProxySQL holds
// (an empty hostgroup waits up to mysql-connect_timeout_server_max) can never
// stall a spec, and clients use TLS unless a spec says otherwise: the first login
// after a pooler pod restart must use TLS (design/046 section 5).

// poolerFlavor is what the Pooler specs need to know about an engine flavor.
type poolerFlavor struct {
	name    string
	mariadb bool
	exec    func(pod, user, password, database, sql string) (string, error)
}

var (
	mysqlPoolerFlavor   = poolerFlavor{name: "mysql", exec: mysqlExec}
	mariadbPoolerFlavor = poolerFlavor{name: "mariadb", mariadb: true, exec: mariadbExec}
)

// image is the instance image of the flavor. The client Pod runs it too: it is
// already loaded into Kind, and the MariaDB lane loads no MySQL image.
func (f poolerFlavor) image() string {
	if f.mariadb {
		return mariadbImage
	}
	return instanceImage
}

// client is the command-line client binary in the flavor's image. The MariaDB
// image ships no `mysql` symlink.
func (f poolerFlavor) client() string {
	if f.mariadb {
		return "mariadb"
	}
	return "mysql"
}

// tlsArgs are the client flags for a TLS or a plain connection. The pooler's
// server certificate is signed by the Cluster CA, which the client Pod does not
// carry, so the certificate is not verified: the specs test that the session is
// encrypted, not the chain.
func (f poolerFlavor) tlsArgs(tls bool) []string {
	switch {
	case f.mariadb && tls:
		return []string{"--ssl", "--skip-ssl-verify-server-cert"}
	case f.mariadb:
		return []string{"--skip-ssl"}
	case tls:
		return []string{"--ssl-mode=REQUIRED"}
	default:
		return []string{"--ssl-mode=DISABLED"}
	}
}

// primaryProbe is a statement that returns the serving instance's hostname and
// must be routed to the writer even with read/write splitting on. MySQL uses a
// locking read (the first split rule); MariaDB runs a plain SELECT inside an
// explicit transaction, which transaction_persistent keeps on the writer.
func (f poolerFlavor) primaryProbe() string {
	if f.mariadb {
		return "BEGIN; SELECT @@hostname; COMMIT;"
	}
	return "SELECT @@hostname FOR UPDATE;"
}

// poolerEnv is one Describe's Cluster, Pooler, client Pod and tenant account.
// The fields are fixed at tree construction; setUp fills the namespace.
type poolerEnv struct {
	f         poolerFlavor
	cluster   string
	pooler    string
	client    string
	user      string
	password  string
	secret    string
	loopTable string
	ns        string
	prevNS    string
}

func newPoolerEnv(f poolerFlavor, cluster string) *poolerEnv {
	return &poolerEnv{
		f:         f,
		cluster:   cluster,
		pooler:    cluster + "-pool",
		client:    cluster + "-client",
		user:      "tenant",
		password:  "tenant-secret",
		secret:    "tenant-pw",
		loopTable: "app.pw_loop",
	}
}

// setUp runs in BeforeAll: a namespace (deleted with DeferCleanup), the Cluster
// rendered by manifest, a Pooler with poolerInstances pods, the client Pod, the
// loop table and the tenant DatabaseUser (SELECT and INSERT on app.*).
func (e *poolerEnv) setUp(
	manifest func(name string, instances int) string, instances, poolerInstances int, split bool,
) {
	GinkgoHelper()
	e.prevNS = testNamespace
	e.ns = createTestNamespace(e.cluster)
	DeferCleanup(func() { deleteTestNamespace(e.ns, e.prevNS) })

	By(fmt.Sprintf("creating a %d-instance %s cluster", instances, e.f.name))
	applyManifest(e.cluster, manifest(e.cluster, instances))
	expectClusterReady(e.cluster, instances, 25*time.Minute)

	By(fmt.Sprintf("creating the Pooler with %d pods (split=%t)", poolerInstances, split))
	applyManifest(e.pooler, poolerManifest(e.pooler, e.cluster, poolerInstances, split, true))
	e.expectReadyInstances(poolerInstances)
	e.expectHealthy()

	By("starting a client pod with the " + e.f.client() + " client")
	_, err := kubectl("run", e.client, "-n", testNamespace, "--restart=Never",
		"--image="+e.f.image(), "--image-pull-policy=IfNotPresent",
		"--command", "--", "sleep", "14400")
	Expect(err).NotTo(HaveOccurred())
	_, err = kubectl("wait", "pod/"+e.client, "-n", testNamespace,
		"--for=condition=Ready", "--timeout="+e2eTimeout(3*time.Minute).String())
	Expect(err).NotTo(HaveOccurred())

	By("creating the loop table and the DatabaseUser")
	e.rootExec(fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (id BIGINT AUTO_INCREMENT PRIMARY KEY, "+
		"host VARCHAR(64), ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP);", e.loopTable))
	applyManifest(e.secret, passwordSecretManifest(e.secret, e.password))
	applyManifest(e.user, databaseUserCustomManifest(e.user, e.cluster, "", e.secret, "delete",
		`    - privileges: ["SELECT", "INSERT"]
      "on": "app.*"`))
}

// rootExec runs sql as root on the current primary and fails the spec on error.
func (e *poolerEnv) rootExec(sql string) string {
	GinkgoHelper()
	out, err := e.f.exec(clusterPrimary(e.cluster), "root", rootPassword(e.cluster), "", sql)
	Expect(err).NotTo(HaveOccurred(), "root SQL on the primary: %s", out)
	return out
}

// createAccount creates name@'%' with SELECT on app.*; extra is appended to
// CREATE USER (for example "REQUIRE X509" or "ACCOUNT LOCK").
func (e *poolerEnv) createAccount(name, password, extra string) {
	GinkgoHelper()
	e.rootExec(fmt.Sprintf("CREATE USER '%[1]s'@'%%' IDENTIFIED BY '%[2]s' %[3]s; "+
		"GRANT SELECT ON app.* TO '%[1]s'@'%%';", name, password, extra))
}

// queryAt runs sql through the client Pod against host:port. On success it
// returns the last output line (a client warning may precede the result); on
// failure the whole output, so the caller can match the error.
func (e *poolerEnv) queryAt(host string, port int, user, password string, tls bool, sql string) (string, error) {
	args := []string{"exec", e.client, "-n", testNamespace, "--",
		"env", "MYSQL_PWD=" + password, "timeout", "5", e.f.client(),
		"-h", host, "-P", strconv.Itoa(port), "-u" + user, "--connect-timeout=3", "-N"}
	args = append(args, e.f.tlsArgs(tls)...)
	args = append(args, "-e", sql)
	out, err := kubectl(args...)
	if err != nil {
		return strings.TrimSpace(out), err
	}
	return strings.TrimSpace(lastLine(out)), nil
}

// via runs sql through the pooler Service over TLS.
func (e *poolerEnv) via(user, password string, port int, sql string) (string, error) {
	return e.queryAt(e.pooler, port, user, password, true, sql)
}

// expectRefused asserts the pooler refuses user's TLS login with password.
func (e *poolerEnv) expectRefused(g Gomega, user, password string) {
	out, err := e.queryAt(e.pooler, 3306, user, password, true, "SELECT 1;")
	g.Expect(err).To(HaveOccurred(), "%s logged in through the pooler: %s", user, out)
	g.Expect(out).To(ContainSubstring("Access denied"), "%s must be refused at authentication", user)
}

func (e *poolerEnv) poolerField(jsonpath string) string {
	out, err := kubectl("get", "pooler", e.pooler, "-n", testNamespace, "-o", "jsonpath="+jsonpath)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(out)
}

func (e *poolerEnv) condition(condType string) string {
	return e.poolerField(fmt.Sprintf(`{.status.conditions[?(@.type=="%s")].status}`, condType))
}

func (e *poolerEnv) expectHealthy() {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		g.Expect(e.condition(mysqlv1alpha1.PoolerConditionRoutingApplied)).To(Equal("True"), "RoutingApplied")
		g.Expect(e.condition(mysqlv1alpha1.PoolerConditionReady)).To(Equal("True"), "Ready")
	}, e2eTimeout(3*time.Minute), 5*time.Second).Should(Succeed())
}

func (e *poolerEnv) expectReadyInstances(n int) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		g.Expect(e.poolerField("{.status.readyInstances}")).To(Equal(strconv.Itoa(n)))
		g.Expect(e.pods()).To(HaveLen(n))
	}, e2eTimeout(5*time.Minute), 5*time.Second).Should(Succeed())
}

// servers is the routing table in status.servers.
func (e *poolerEnv) servers() ([]mysqlv1alpha1.PoolerServer, error) {
	out, err := kubectl("get", "pooler", e.pooler, "-n", testNamespace, "-o", "jsonpath={.status.servers}")
	if err != nil {
		return nil, err
	}
	var servers []mysqlv1alpha1.PoolerServer
	if strings.TrimSpace(out) == "" {
		return nil, nil
	}
	if err := json.Unmarshal([]byte(out), &servers); err != nil {
		return nil, fmt.Errorf("decoding status.servers %q: %w", out, err)
	}
	return servers, nil
}

// serverState is instance's state in hostgroup, or "" when it is not listed.
func (e *poolerEnv) serverState(g Gomega, hostgroup, instance string) string {
	servers, err := e.servers()
	g.Expect(err).NotTo(HaveOccurred())
	for _, s := range servers {
		if s.Hostgroup == hostgroup && s.Instance == instance {
			return s.State
		}
	}
	return ""
}

// writerInstance is the instance listed ONLINE in the writer hostgroup.
func (e *poolerEnv) writerInstance() string {
	servers, err := e.servers()
	if err != nil {
		return ""
	}
	for _, s := range servers {
		if s.Hostgroup == mysqlv1alpha1.PoolerHostgroupWriter && s.State == mysqlv1alpha1.PoolerServerOnline {
			return s.Instance
		}
	}
	return ""
}

// skipped renders status.skippedUsers as name@host=reason lines.
func (e *poolerEnv) skipped() string {
	return e.poolerField(`{range .status.skippedUsers[*]}{.name}@{.host}={.reason}{"\n"}{end}`)
}

// triggerUserSync bumps the sync-users annotation. Each pooler pod syncs
// accounts on the change (after a 2 s debounce) and the operator re-reads the
// skipped accounts, so a spec need not wait out the 30 s periodic sync.
func (e *poolerEnv) triggerUserSync() {
	GinkgoHelper()
	value := fmt.Sprintf("e2e-%d", time.Now().UnixNano())
	Eventually(func() error {
		out, err := kubectl("annotate", "pooler", e.pooler, "-n", testNamespace,
			"mysql.cnmsql.co/sync-users="+value, "--overwrite")
		if err != nil && !isTransientWebhookError(out, err) {
			StopTrying("annotate rejected").Wrap(err).Now()
		}
		return err
	}, e2eTimeout(2*time.Minute), 2*time.Second).Should(Succeed())
}

// patch merges a spec patch into the Pooler, retrying a momentarily
// unreachable admission webhook.
func (e *poolerEnv) patch(spec string) {
	GinkgoHelper()
	Eventually(func() error {
		out, err := kubectl("patch", "pooler", e.pooler, "-n", testNamespace,
			"--type=merge", "-p", `{"spec":`+spec+`}`)
		if err != nil && !isTransientWebhookError(out, err) {
			StopTrying("patch rejected").Wrap(err).Now()
		}
		return err
	}, e2eTimeout(2*time.Minute), 2*time.Second).Should(Succeed())
}

// pods lists the pooler's pods that are not terminating.
func (e *poolerEnv) pods() []string {
	out, err := kubectl("get", "pods", "-n", testNamespace, "-l", mysqlv1alpha1.PoolerLabelName+"="+e.pooler,
		"-o", `jsonpath={range .items[*]}{.metadata.name}={.metadata.deletionTimestamp}{"\n"}{end}`)
	if err != nil {
		return nil
	}
	var pods []string
	for line := range strings.Lines(out) {
		name, deleting, _ := strings.Cut(strings.TrimSpace(line), "=")
		if name != "" && deleting == "" {
			pods = append(pods, name)
		}
	}
	return pods
}

// podIP returns a Ready pod's IP, so a spec can reach one pooler pod directly
// rather than through the Service.
func podIP(g Gomega, pod string) string {
	out, err := kubectl("get", "pod", pod, "-n", testNamespace, "-o",
		`jsonpath={.status.conditions[?(@.type=="Ready")].status} {.status.podIP}`)
	g.Expect(err).NotTo(HaveOccurred())
	fields := strings.Fields(out)
	g.Expect(fields).To(HaveLen(2), "pod %s has no IP yet: %q", pod, out)
	g.Expect(fields[0]).To(Equal("True"), "pod %s is not Ready", pod)
	return fields[1]
}

// dumpOnFailure prints the Pooler and its pods' logs after a failed spec.
func (e *poolerEnv) dumpOnFailure() {
	if !CurrentSpecReport().Failed() || e.ns == "" {
		return
	}
	out, _ := kubectl("get", "pooler", e.pooler, "-n", testNamespace, "-o", "yaml")
	_, _ = fmt.Fprintf(GinkgoWriter, "\npooler %s:\n%s\n", e.pooler, out)
	out, _ = kubectl("logs", "-l", mysqlv1alpha1.PoolerLabelName+"="+e.pooler, "-n", testNamespace,
		"--all-containers", "--prefix", "--tail=200")
	_, _ = fmt.Fprintf(GinkgoWriter, "\npooler pod logs:\n%s\n", out)
}

// poolerLoopOp is one statement a background client loop runs every round.
type poolerLoopOp struct {
	tag  string
	port int
	sql  string
}

func (e *poolerEnv) insertOp() poolerLoopOp {
	return poolerLoopOp{tag: "w", port: 3306, sql: fmt.Sprintf("INSERT INTO %s (host) VALUES (@@hostname)", e.loopTable)}
}

// poolerLoop is a client loop running in the client Pod, detached from the
// kubectl exec that started it. Each round runs every op once, logs
// "<epoch ms> <tag> ok|err" per op, then sleeps 200 ms.
type poolerLoop struct {
	e    *poolerEnv
	name string
	tags []string
}

// poolerLoopTail is how many more successes every op must log after stop is
// called. It proves the loop kept succeeding after whatever the spec did, and
// gives the gap checks enough samples even when the disruption was quick.
const poolerLoopTail = 10

// startLoop starts the loop as the tenant user over TLS and waits until every
// op has succeeded once.
func (e *poolerEnv) startLoop(name string, ops ...poolerLoopOp) *poolerLoop {
	GinkgoHelper()
	var body strings.Builder
	tls := strings.Join(e.f.tlsArgs(true), " ")
	for _, op := range ops {
		fmt.Fprintf(&body, `  if timeout 5 %[1]s -h %[2]s -P%[3]d -u%[4]s %[5]s --connect-timeout=3 -N \
      -e "%[6]s" >/dev/null 2>&1; then
    echo "$(date +%%s%%3N) %[7]s ok" >> /tmp/%[8]s.log
  else
    echo "$(date +%%s%%3N) %[7]s err" >> /tmp/%[8]s.log
  fi
`, e.f.client(), e.pooler, op.port, e.user, tls, op.sql, op.tag, name)
	}
	script := fmt.Sprintf(`rm -f /tmp/%[1]s.stop /tmp/%[1]s.log /tmp/%[1]s.done
cat > /tmp/%[1]s.sh <<'LOOP'
trap 'touch /tmp/%[1]s.done' EXIT
while [ ! -f /tmp/%[1]s.stop ]; do
%[2]s  sleep 0.2
done
LOOP
MYSQL_PWD='%[3]s' setsid bash /tmp/%[1]s.sh </dev/null >/dev/null 2>&1 &`, name, body.String(), e.password)
	_, err := kubectl("exec", e.client, "-n", testNamespace, "--", "bash", "-c", script)
	Expect(err).NotTo(HaveOccurred())

	l := &poolerLoop{e: e, name: name}
	for _, op := range ops {
		l.tags = append(l.tags, op.tag)
	}
	// A failed spec must not leave the loop writing into the next one.
	DeferCleanup(func() {
		_, _ = kubectl("exec", e.client, "-n", testNamespace, "--", "touch", "/tmp/"+name+".stop")
	})
	for _, op := range ops {
		Eventually(func() string {
			out, _ := kubectl("exec", e.client, "-n", testNamespace, "--", "sh", "-c",
				fmt.Sprintf("grep -c ' %s ok$' /tmp/%s.log || true", op.tag, name))
			return strings.TrimSpace(out)
		}, e2eTimeout(60*time.Second), 2*time.Second).ShouldNot(Or(Equal("0"), BeEmpty()),
			func() string { return "loop log:\n" + l.log() })
	}
	return l
}

func (l *poolerLoop) log() string {
	out, _ := kubectl("exec", l.e.client, "-n", testNamespace, "--", "cat", "/tmp/"+l.name+".log")
	return out
}

// okCount is how many successful rounds of tag the loop has logged so far.
func (l *poolerLoop) okCount(tag string) int {
	out, _ := kubectl("exec", l.e.client, "-n", testNamespace, "--", "sh", "-c",
		fmt.Sprintf("grep -c ' %s ok$' /tmp/%s.log || true", tag, l.name))
	n, _ := strconv.Atoi(strings.TrimSpace(out))
	return n
}

// stop lets every op succeed poolerLoopTail more times, then stops the loop,
// waits for it to exit and returns its parsed log.
func (l *poolerLoop) stop() poolerLoopLog {
	GinkgoHelper()
	for _, tag := range l.tags {
		want := l.okCount(tag) + poolerLoopTail
		Eventually(func() int { return l.okCount(tag) }, e2eTimeout(time.Minute), time.Second).
			Should(BeNumerically(">=", want),
				func() string { return fmt.Sprintf("the %q loop stopped succeeding; loop log:\n%s", tag, l.log()) })
	}
	_, err := kubectl("exec", l.e.client, "-n", testNamespace, "--", "touch", "/tmp/"+l.name+".stop")
	Expect(err).NotTo(HaveOccurred())
	Eventually(func() error {
		_, err := kubectl("exec", l.e.client, "-n", testNamespace, "--", "test", "-f", "/tmp/"+l.name+".done")
		return err
	}, e2eTimeout(time.Minute), time.Second).Should(Succeed(), "the client loop did not exit")
	return parsePoolerLoopLog(l.log())
}

type poolerLoopEntry struct {
	at  time.Time
	tag string
	ok  bool
}

type poolerLoopLog struct {
	raw     string
	entries []poolerLoopEntry
}

func parsePoolerLoopLog(raw string) poolerLoopLog {
	l := poolerLoopLog{raw: raw}
	for line := range strings.Lines(raw) {
		f := strings.Fields(line)
		if len(f) != 3 {
			continue
		}
		ms, err := strconv.ParseInt(f[0], 10, 64)
		if err != nil {
			continue
		}
		l.entries = append(l.entries, poolerLoopEntry{at: time.UnixMilli(ms), tag: f[1], ok: f[2] == "ok"})
	}
	return l
}

// longestGap is the number of successful rounds of tag and the longest time
// between two consecutive successes.
func (l poolerLoopLog) longestGap(tag string) (int, time.Duration) {
	var last time.Time
	var longest time.Duration
	oks := 0
	for _, e := range l.entries {
		if e.tag != tag || !e.ok {
			continue
		}
		oks++
		if !last.IsZero() && e.at.Sub(last) > longest {
			longest = e.at.Sub(last)
		}
		last = e.at
	}
	return oks, longest
}

// longestGapEndingAfter finds the longest gap between consecutive successes of
// tag among the gaps that end after t, and returns its end (the success that
// closed it) and its length.
func (l poolerLoopLog) longestGapEndingAfter(tag string, t time.Time) (time.Time, time.Duration, bool) {
	var last, end time.Time
	var longest time.Duration
	found := false
	for _, e := range l.entries {
		if e.tag != tag || !e.ok {
			continue
		}
		if e.at.After(t) && !last.IsZero() && (!found || e.at.Sub(last) > longest) {
			longest, end, found = e.at.Sub(last), e.at, true
		}
		last = e.at
	}
	return end, longest, found
}

// expectNoGapOver asserts tag kept succeeding with no gap of maxGap or more.
func (l poolerLoopLog) expectNoGapOver(tag string, maxGap time.Duration) {
	GinkgoHelper()
	oks, longest := l.longestGap(tag)
	Expect(oks).To(BeNumerically(">", 10), "the %q loop barely succeeded; loop log:\n%s", tag, l.raw)
	Expect(longest).To(BeNumerically("<", maxGap),
		"longest gap between successful %q rounds; loop log:\n%s", tag, l.raw)
}

func poolerManifest(name, cluster string, instances int, split, readOnlyPort bool) string {
	return fmt.Sprintf(`apiVersion: mysql.cnmsql.co/v1alpha1
kind: Pooler
metadata:
  name: %s
  namespace: %s
spec:
  cluster:
    name: %s
  instances: %d
  imageName: %s
  readOnlyPort: %t
  readWriteSplit:
    enabled: %t
`, name, testNamespace, cluster, instances, proxysqlImage, readOnlyPort, split)
}

// lastLine returns the last non-empty line of out, so a client warning printed
// before the result (for example a deprecation notice) does not pollute it.
func lastLine(out string) string {
	lines := strings.Split(strings.TrimSpace(out), "\n")
	return lines[len(lines)-1]
}
