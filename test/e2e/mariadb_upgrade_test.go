//go:build e2e
// +build e2e

package e2e

import (
	"fmt"
	"strings"

	. "github.com/onsi/ginkgo/v2"
)

var _ = Describe("MariaDB major-version upgrade admission", Ordered, Label("feature", "mariadb"), func() {
	const cluster = "mdb-upgrade-guard"

	BeforeAll(func() {
		applyManifest("mdb-upgrade-catalog", mariadbUpgradeCatalogManifest("mdb-upgrade-catalog", testNamespace))
	})

	AfterAll(func() {
		deleteManifest("mdb-upgrade-catalog", mariadbUpgradeCatalogManifest("mdb-upgrade-catalog", testNamespace))
	})

	It("rejects a skipped LTS and allows a hop to the next LTS", func() {
		By("creating a MariaDB cluster pinned to series 10.11")
		applyManifest(cluster, mariadbCatalogClusterManifest(cluster, testNamespace, "10.11"))
		DeferCleanup(func() { deleteCluster(cluster) })

		By("rejecting a skip straight to 12.3")
		expectApplyRejected(cluster, mariadbCatalogClusterManifest(cluster, testNamespace, "12.3"), "11.4")

		By("allowing the hop to the next LTS, 11.4")
		applyManifest(cluster, mariadbCatalogClusterManifest(cluster, testNamespace, "11.4"))

		By("rejecting 11.4 straight to 12.3, which skips the 11.8 LTS")
		expectApplyRejected(cluster, mariadbCatalogClusterManifest(cluster, testNamespace, "12.3"), "11.8")

		By("allowing the hop to the next LTS, 11.8")
		applyManifest(cluster, mariadbCatalogClusterManifest(cluster, testNamespace, "11.8"))

		By("allowing a hop to the rolling series 12.2")
		applyManifest(cluster, mariadbCatalogClusterManifest(cluster, testNamespace, "12.2"))

		By("allowing the hop on to the 12.3 LTS")
		applyManifest(cluster, mariadbCatalogClusterManifest(cluster, testNamespace, "12.3"))

		By("rejecting a downgrade from 12.3")
		expectApplyRejected(cluster, mariadbCatalogClusterManifest(cluster, testNamespace, "11.8"), "downgrade")
	})

	It("rejects a cluster that sets both imageName and imageCatalogRef on create", func() {
		manifest := strings.Replace(
			mariadbCatalogClusterManifest("mdb-upgrade-both", testNamespace, "10.11"),
			"  storage:",
			"  imageName: "+mariadbImage+"\n  storage:", 1)
		expectApplyRejected("mdb-upgrade-both", manifest, "mutually exclusive")
	})

	It("rejects an invalid flavor transition", func() {
		By("creating a MariaDB cluster")
		applyManifest("mdb-flavor-test", mariadbClusterManifest("mdb-flavor-test"))
		DeferCleanup(func() { deleteCluster("mdb-flavor-test") })

		By("rejecting a flavor change to mysql")
		manifest := strings.Replace(
			mariadbClusterManifest("mdb-flavor-test"),
			"flavor: mariadb", "flavor: mysql", 1)
		expectApplyRejected("mdb-flavor-test", manifest, "immutable")
	})

	It("rejects a MariaDB cluster with groupReplication", func() {
		manifest := fmt.Sprintf(`apiVersion: mysql.cnmsql.co/v1alpha1
kind: Cluster
metadata:
  name: mdb-gr-reject
  namespace: %s
spec:
  flavor: mariadb
  instances: 1
  imageName: %s
  replication:
    mode: groupReplication
  storage:
    size: 2Gi
%s
  mysql:
    binlogFormat: ROW
%s
  bootstrap:
    initdb: {}
`, testNamespace, mariadbImage, e2eInstanceResources, e2eMySQLParameters)
		expectApplyRejected("mdb-gr-reject", manifest, "group replication")
	})
})

func mariadbUpgradeCatalogManifest(name, ns string) string {
	return fmt.Sprintf(`apiVersion: mysql.cnmsql.co/v1alpha1
kind: ImageCatalog
metadata:
  name: %s
  namespace: %s
spec:
  images:
    - series: "10.11"
      image: %s
    - series: "11.4"
      image: %s
    - series: "11.8"
      image: %s
    - series: "12.2"
      image: %s
    - series: "12.3"
      image: %s
`, name, ns, mariadbImage, mariadbImage, mariadbImage, mariadbImage, mariadbImage)
}

func mariadbCatalogClusterManifest(name, ns, series string) string {
	return fmt.Sprintf(`apiVersion: mysql.cnmsql.co/v1alpha1
kind: Cluster
metadata:
  name: %s
  namespace: %s
spec:
  flavor: mariadb
  instances: 1
  imageCatalogRef:
    kind: ImageCatalog
    name: mdb-upgrade-catalog
    series: "%s"
  upgrade:
    backupBeforeUpgrade: false
  storage:
    size: 2Gi
%s
  mysql:
    binlogFormat: ROW
%s
  bootstrap:
    initdb:
      database: app
      owner: app
`, name, ns, series, e2eInstanceResources, e2eMySQLParameters)
}
