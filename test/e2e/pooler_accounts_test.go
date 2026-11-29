//go:build e2e
// +build e2e

package e2e

import (
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	mysqlv1alpha1 "github.com/cnmsql/cnmsql/api/v1alpha1"
)

// Which accounts the pooler proxies and how it authenticates them
// (design/046-pooler.md section 5, docs/src/pooler.md "Accounts the pooler
// proxies" and "Clients must use TLS"). A single-instance Cluster is enough:
// these specs never route to a replica. The Pooler runs one pod so that a
// login which caches a password in ProxySQL and the login that relies on it
// reach the same pod.
var _ = Describe("Pooler accounts and TLS", Ordered, Label("feature"), func() {
	// syncTriggerBound is how long a sync triggered by the sync-users
	// annotation may take to show: a 2 s debounce, one /pooler/users read and a
	// LOAD MYSQL USERS TO RUNTIME. It sits below the 30 s periodic sync on
	// purpose, and is not scaled, so a broken trigger cannot be hidden by the
	// next periodic tick.
	const syncTriggerBound = 20 * time.Second

	e := newPoolerEnv(mysqlPoolerFlavor, "pla")

	BeforeAll(func() { e.setUp(basicClusterManifest, 1, 1, false) })
	AfterEach(e.dumpOnFailure)

	// expectProxied waits until user can log in through the pooler over TLS.
	expectProxied := func(user, password string) {
		GinkgoHelper()
		Eventually(func(g Gomega) {
			out, err := e.via(user, password, 3306, "SELECT 1;")
			g.Expect(err).NotTo(HaveOccurred(), out)
			g.Expect(out).To(Equal("1"))
		}, e2eTimeout(45*time.Second), 2*time.Second).Should(Succeed())
	}

	It("refuses root and every operator account through the pooler", func() {
		const canary, canaryPass = "canary", "canary-secret"
		const reservedTenant, reservedPass = "cnmsql_tenant", "cnmsql-tenant-secret"

		By("creating a tenant account under the reserved cnmsql_ prefix and a canary account")
		e.createAccount(reservedTenant, reservedPass, "")
		e.createAccount(canary, canaryPass, "")
		e.triggerUserSync()
		// The canary proves a sync ran after both accounts existed.
		expectProxied(canary, canaryPass)

		// Each operator account is tried with its real password, read from its
		// Secret, so a refusal is the pooler's exclusion and not a typo.
		// cnmsql_metrics has no password and is pinned to localhost.
		accounts := []struct{ user, secret, password string }{
			{user: "root", secret: e.cluster + "-root"},
			{user: "cnmsql_control", secret: e.cluster + "-control"},
			{user: "cnmsql_repl", secret: e.cluster + "-replication"},
			{user: "cnmsql_backup", secret: e.cluster + "-backup"},
			{user: "cnmsql_dump", secret: e.cluster + "-dump"},
			{user: "cnmsql_pooler_monitor", secret: e.cluster + "-pooler-monitor"},
			{user: "cnmsql_metrics"},
			{user: reservedTenant, password: reservedPass},
		}
		for _, a := range accounts {
			password := a.password
			if a.secret != "" {
				password = secretPassword(a.secret)
			}
			By("refusing " + a.user)
			e.expectRefused(Default, a.user, password)
		}
	})

	It("skips certificate-bound and locked accounts and reports why", func() {
		const certUser, lockedUser, password = "certacct", "lockedacct", "skipped-secret"
		e.createAccount(certUser, password, "REQUIRE X509")
		e.createAccount(lockedUser, password, "ACCOUNT LOCK")
		e.triggerUserSync()

		By("listing both in status.skippedUsers")
		Eventually(func(g Gomega) {
			out := e.skipped()
			g.Expect(out).To(ContainSubstring(certUser + "@%=" + mysqlv1alpha1.PoolerSkipCertificateRequired))
			g.Expect(out).To(ContainSubstring(lockedUser + "@%=" + mysqlv1alpha1.PoolerSkipLocked))
		}, e2eTimeout(2*time.Minute), 3*time.Second).Should(Succeed())

		// If the X509 account were proxied, the pooler's own certificate would
		// satisfy REQUIRE X509 at the backend for a client that only knows the
		// password.
		By("refusing both through the pooler")
		e.expectRefused(Default, certUser, password)
		e.expectRefused(Default, lockedUser, password)
	})

	It("proxies a REQUIRE SSL account only over TLS", func() {
		const sslUser, sslPass = "sslacct", "sslacct-secret"
		e.createAccount(sslUser, sslPass, "REQUIRE SSL")
		e.triggerUserSync()
		expectProxied(sslUser, sslPass)

		// The TLS login above cached the password, so a plain login of an
		// account without REQUIRE SSL would now pass (see the first-login spec
		// below). This one is synced with use_ssl=1 and must stay refused.
		By("refusing it without TLS, even after a TLS login")
		for range 3 {
			out, err := e.queryAt(e.pooler, 3306, sslUser, sslPass, false, "SELECT 1;")
			Expect(err).To(HaveOccurred(), "a REQUIRE SSL account logged in without TLS: %s", out)
		}
	})

	It("refuses a dropped account once the triggered sync runs", func() {
		const dropUser, dropPass = "dropacct", "dropacct-secret"
		e.createAccount(dropUser, dropPass, "")
		e.triggerUserSync()
		expectProxied(dropUser, dropPass)

		e.rootExec("DROP USER '" + dropUser + "'@'%';")
		e.triggerUserSync()
		Eventually(func(g Gomega) {
			e.expectRefused(g, dropUser, dropPass)
		}, syncTriggerBound, 2*time.Second).Should(Succeed())
	})

	It("accepts a rotated DatabaseUser password and refuses the old one", func() {
		const rotated = "tenant-rotated"
		old := e.password
		expectProxied(e.user, old)

		By("rotating the DatabaseUser password Secret")
		applyManifest(e.secret, passwordSecretManifest(e.secret, rotated))
		primary := clusterPrimary(e.cluster)
		Eventually(func(g Gomega) {
			out, err := e.f.exec(primary, e.user, rotated, "", "SELECT 1;")
			g.Expect(err).NotTo(HaveOccurred(), out)
		}, e2eTimeout(3*time.Minute), 2*time.Second).Should(Succeed(), "mysqld never took the new password")
		e.password = rotated

		// The DatabaseUser change triggers a sync; the 30 s periodic sync is
		// the fallback, so 60 s covers both. The first login with the new
		// password must use TLS (via does).
		By("accepting the new password through the pooler")
		Eventually(func(g Gomega) {
			out, err := e.via(e.user, rotated, 3306, "SELECT 1;")
			g.Expect(err).NotTo(HaveOccurred(), out)
			g.Expect(out).To(Equal("1"))
		}, e2eTimeout(60*time.Second), 2*time.Second).Should(Succeed())

		By("refusing the old password")
		Eventually(func(g Gomega) {
			e.expectRefused(g, e.user, old)
		}, e2eTimeout(60*time.Second), 2*time.Second).Should(Succeed())
	})

	It("needs one TLS login after a pooler pod restart before plain logins work", func() {
		const tlsUser, tlsPass = "tlsacct", "tlsacct-secret"
		e.createAccount(tlsUser, tlsPass, "")
		e.triggerUserSync()
		expectProxied(tlsUser, tlsPass)

		plain := func() (string, error) {
			return e.queryAt(e.pooler, 3306, tlsUser, tlsPass, false, "SELECT 1;")
		}
		expectPlainWorks := func() {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				out, err := plain()
				g.Expect(err).NotTo(HaveOccurred(), out)
				g.Expect(out).To(Equal("1"))
			}, e2eTimeout(30*time.Second), 2*time.Second).Should(Succeed())
		}

		By("logging in without TLS once a TLS login cached the password")
		expectPlainWorks()

		By("restarting the pooler pod")
		pods := e.pods()
		Expect(pods).To(HaveLen(1))
		_, err := kubectl("delete", "pod", pods[0], "-n", testNamespace, "--wait=false")
		Expect(err).NotTo(HaveOccurred())
		Eventually(func(g Gomega) {
			current := e.pods()
			g.Expect(current).To(HaveLen(1))
			g.Expect(current[0]).NotTo(Equal(pods[0]))
			podIP(g, current[0])
		}, e2eTimeout(5*time.Minute), 3*time.Second).Should(Succeed())
		// The pod is Ready only once it has loaded the accounts, so a refusal
		// below is the authentication rule, not a missing user.
		e.expectReadyInstances(1)
		e.expectHealthy()

		By("refusing a plain login before any TLS login on the new pod")
		out, err := plain()
		Expect(err).To(HaveOccurred(), "a plain login worked before any TLS login: %s", out)
		// 2061: caching_sha2_password requires a secure connection; 1045 when
		// the client asks for the RSA key ProxySQL does not serve (spike notes).
		Expect(out).To(MatchRegexp(`ERROR (2061|1045)`))

		By("logging in over TLS, then without it")
		expectProxied(tlsUser, tlsPass)
		expectPlainWorks()
	})
})
