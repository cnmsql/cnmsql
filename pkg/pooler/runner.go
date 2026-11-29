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

package pooler

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql" // database/sql driver for the admin interface
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/client/config"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/cnmsql/cnmsql/api/v1alpha1"
	"github.com/cnmsql/cnmsql/pkg/pooler/admin"
)

const (
	// minMajor is the oldest supported ProxySQL major version (design 045 §7).
	minMajor = 3
	// routingRetryDelay spaces retries of a routing apply that failed.
	routingRetryDelay = 5 * time.Second
	// userRetryDelay spaces user syncs until the first one succeeds.
	userRetryDelay = 5 * time.Second
	// userSyncDebounce is the least time between two syncs triggered by the
	// sync-users annotation: at operator start every DatabaseUser bumps it.
	userSyncDebounce = 2 * time.Second
	// adminPollInterval spaces connection attempts to a starting ProxySQL.
	adminPollInterval = 500 * time.Millisecond
	// drainPollInterval spaces the connection-pool reads of prestop.
	drainPollInterval = time.Second
)

// RunOptions configures the in-pod pooler manager.
type RunOptions struct {
	PoolerName, Namespace, ClusterName, PodName string
	// ConfigDir receives proxysql.cnf (/controller/proxysql).
	ConfigDir string
	// DataDir is ProxySQL's datadir (/var/lib/proxysql).
	DataDir string
	// SecretsDir holds the mounted Secrets (/etc/cnmsql/pooler).
	SecretsDir string
	// SyncPeriod spaces the periodic user syncs (30s).
	SyncPeriod time.Duration
}

// runner is the state of one `manager pooler run`.
type runner struct {
	opts    RunOptions
	health  *health
	applier *admin.Applier
	users   UserSource
	monitor *monitorSync

	// syncNow asks the user loop for an early sync.
	syncNow chan struct{}

	mu      sync.Mutex
	servers []v1alpha1.PoolerServer
	// paused is the PROXYSQL PAUSE state last applied; a fresh ProxySQL runs.
	paused bool
}

// Run writes proxysql.cnf, supervises proxysql as a child, applies the
// routing from the pod's Pooler, syncs users from the Cluster and serves the
// health endpoints. It returns nil once ctx is cancelled and the child exited,
// and an error when the child exits on its own.
func Run(ctx context.Context, opts RunOptions) error {
	log := logf.FromContext(ctx).WithValues("pooler", opts.PoolerName, "namespace", opts.Namespace, "pod", opts.PodName)
	ctx = logf.IntoContext(ctx, log)
	if opts.SecretsDir == "" {
		opts.SecretsDir = DefaultSecretsDir
	}
	if opts.SyncPeriod <= 0 {
		opts.SyncPeriod = 30 * time.Second
	}
	tls := tlsPathsIn(opts.SecretsDir)

	adminPassword, err := readSecretFile(filepath.Join(opts.SecretsDir, "admin", "password"))
	if err != nil {
		return err
	}
	monitor, err := readMonitorConfig(filepath.Join(opts.SecretsDir, monitorSubdir))
	if err != nil {
		return err
	}
	cfgPath, err := writeConfig(opts.ConfigDir, renderConfig(adminPassword, monitor.Username, monitor.Password, tls))
	if err != nil {
		return err
	}
	if err := prepareDataDir(opts.DataDir, tls); err != nil {
		return err
	}

	r := &runner{
		opts:    opts,
		health:  newHealth(net.JoinHostPort("127.0.0.1", strconv.Itoa(mainPort))),
		users:   newHTTPUserSource(tls),
		monitor: &monitorSync{dir: filepath.Join(opts.SecretsDir, monitorSubdir)},
		syncNow: make(chan struct{}, 1),
	}

	srv := &http.Server{Addr: healthAddr, Handler: r.health.handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error(err, "Health server failed")
		}
	}()
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	child := exec.Command("proxysql", "--foreground", "-c", cfgPath, "-D", opts.DataDir)
	child.Stdout, child.Stderr = os.Stdout, os.Stderr
	if err := child.Start(); err != nil {
		return fmt.Errorf("starting proxysql: %w", err)
	}
	r.health.setChildRunning(true)
	log.Info("Started ProxySQL", "pid", child.Process.Pid)
	exited := make(chan error, 1)
	go func() {
		err := child.Wait()
		r.health.setChildRunning(false)
		exited <- err
	}()

	workCtx, cancelWork := context.WithCancel(ctx)
	defer cancelWork()
	go r.work(workCtx, adminPassword)

	select {
	case err := <-exited:
		cancelWork()
		if err == nil {
			err = errors.New("proxysql exited")
		}
		return fmt.Errorf("proxysql exited: %w", err)
	case <-ctx.Done():
		cancelWork()
		log.Info("Stopping ProxySQL")
		_ = child.Process.Signal(syscall.SIGTERM)
		<-exited
		return nil
	}
}

// prepareDataDir installs the frontend certificate and drops a database left
// by a previous run of the container, so proxysql.cnf is always authoritative.
func prepareDataDir(dataDir string, tls TLSPaths) error {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return fmt.Errorf("creating data directory: %w", err)
	}
	for _, name := range []string{"proxysql.db", "proxysql.db-wal", "proxysql.db-shm"} {
		if err := os.Remove(filepath.Join(dataDir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("removing stale %s: %w", name, err)
		}
	}
	return installFrontendTLS(tls, dataDir)
}

// work connects to the admin interface, checks the version, then applies the
// Pooler and runs the user loop until ctx is done. A failure here leaves the
// pod unready; the child keeps running.
func (r *runner) work(ctx context.Context, adminPassword string) {
	log := logf.FromContext(ctx)
	db, err := sql.Open("mysql", adminDSN(adminPassword))
	if err != nil {
		log.Error(err, "Could not open the ProxySQL admin interface")
		return
	}
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(2)
	r.applier = &admin.Applier{DB: db}

	if !waitForAdmin(ctx, db) {
		return
	}
	major, minor, patch, err := r.applier.Version(ctx)
	if err != nil {
		log.Error(err, "Could not read the ProxySQL version")
		r.health.setUnsupported("could not read the ProxySQL version")
		return
	}
	if major < minMajor {
		msg := fmt.Sprintf("ProxySQL %d.%d.%d is below the supported minimum %d.0", major, minor, patch, minMajor)
		log.Info("Refused to go ready on an unsupported ProxySQL version", "version",
			fmt.Sprintf("%d.%d.%d", major, minor, patch), "minimum", fmt.Sprintf("%d.0", minMajor))
		r.health.setUnsupported(msg)
		return
	}

	if err := r.watchPooler(ctx); err != nil && ctx.Err() == nil {
		log.Error(err, "Pooler watch failed")
	}
}

// waitForAdmin polls the admin interface until it answers or ctx is done.
func waitForAdmin(ctx context.Context, db *sql.DB) bool {
	t := time.NewTicker(adminPollInterval)
	defer t.Stop()
	for {
		pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := db.PingContext(pingCtx)
		cancel()
		if err == nil {
			return true
		}
		select {
		case <-ctx.Done():
			return false
		case <-t.C:
		}
	}
}

// watchPooler watches the pod's own Pooler through a cache restricted to its
// name (the pod's Role grants get/list/watch on that name only) and applies
// every change. The user loop starts once the Pooler was read.
func (r *runner) watchPooler(ctx context.Context) error {
	log := logf.FromContext(ctx)
	cfg, err := ctrlconfig.GetConfig()
	if err != nil {
		return err
	}
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		return err
	}
	c, err := cache.New(cfg, cache.Options{
		Scheme: scheme,
		DefaultNamespaces: map[string]cache.Config{r.opts.Namespace: {
			FieldSelector: fields.OneTermEqualSelector("metadata.name", r.opts.PoolerName),
		}},
	})
	if err != nil {
		return err
	}
	informer, err := c.GetInformer(ctx, &v1alpha1.Pooler{})
	if err != nil {
		return err
	}
	changed := make(chan struct{}, 1)
	notify := func() {
		select {
		case changed <- struct{}{}:
		default:
		}
	}
	if _, err := informer.AddEventHandler(toolscache.ResourceEventHandlerFuncs{
		AddFunc:    func(any) { notify() },
		UpdateFunc: func(any, any) { notify() },
		DeleteFunc: func(any) { notify() },
	}); err != nil {
		return err
	}
	go func() {
		if err := c.Start(ctx); err != nil && ctx.Err() == nil {
			log.Error(err, "Pooler cache stopped")
		}
	}()
	if !c.WaitForCacheSync(ctx) {
		return errors.New("pooler cache did not sync")
	}

	key := types.NamespacedName{Namespace: r.opts.Namespace, Name: r.opts.PoolerName}
	var retry <-chan time.Time
	var lastAnnotation string
	userLoopStarted := false
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-changed:
		case <-retry:
		}
		retry = nil
		p := &v1alpha1.Pooler{}
		if err := c.Get(ctx, key, p); err != nil {
			log.Info("Could not read the Pooler", "error", err.Error())
			retry = time.After(routingRetryDelay)
			continue
		}
		r.setServers(p.Status.Servers)
		annotation := p.Annotations[SyncUsersAnnotation]
		if userLoopStarted && annotation != lastAnnotation {
			r.requestUserSync()
		}
		lastAnnotation = annotation
		if !userLoopStarted {
			userLoopStarted = true
			go r.userLoop(ctx)
		}
		if err := r.applyRouting(ctx, p); err != nil {
			log.Error(err, "Could not apply the pooler routing")
			retry = time.After(routingRetryDelay)
		}
	}
}

func (r *runner) setServers(servers []v1alpha1.PoolerServer) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.servers = slices.Clone(servers)
}

func (r *runner) currentServers() []v1alpha1.PoolerServer {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.servers)
}

// applyRouting applies the servers, query rules, variables and pause state of
// p, and records the routing hash of exactly what was applied. Nothing is sent
// when the hash already matches.
func (r *runner) applyRouting(ctx context.Context, p *v1alpha1.Pooler) error {
	hash := RoutingHash(p.Status.Servers, &p.Spec)
	if hash == r.health.applied() {
		return nil
	}
	if err := r.applier.ApplyServers(ctx, p.Status.Servers); err != nil {
		return err
	}
	if err := r.applier.ApplyRules(ctx, p.SplitEnabled(), p.ReadOnlyPortEnabled()); err != nil {
		return err
	}
	var params map[string]string
	if p.Spec.ProxySQL != nil {
		params = p.Spec.ProxySQL.Parameters
	}
	if err := r.applier.ApplyVariables(ctx, params); err != nil {
		return err
	}
	// PROXYSQL PAUSE/RESUME fail when ProxySQL is already in that state.
	if p.Spec.Paused != r.paused {
		if err := r.applier.SetPaused(ctx, p.Spec.Paused); err != nil {
			return err
		}
		r.paused = p.Spec.Paused
	}
	r.health.markServersApplied(hash)
	logf.FromContext(ctx).Info("Applied pooler routing", "servers", len(p.Status.Servers), "hash", hash)
	return nil
}

// requestUserSync asks the user loop for an early sync; requests coalesce.
func (r *runner) requestUserSync() {
	select {
	case r.syncNow <- struct{}{}:
	default:
	}
}

// userLoop syncs the monitor account and the users at start, every
// SyncPeriod, and on request, at most once per userSyncDebounce for requests.
// Until a sync succeeds, failures are retried every userRetryDelay.
func (r *runner) userLoop(ctx context.Context) {
	ticker := time.NewTicker(r.opts.SyncPeriod)
	defer ticker.Stop()
	var pending <-chan time.Time
	var last time.Time
	run := func() {
		last = time.Now()
		if !r.syncUsers(ctx) && !r.health.usersSynced() {
			pending = time.After(userRetryDelay)
		}
	}
	run()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pending = nil
			run()
		case <-r.syncNow:
			if pending == nil {
				pending = time.After(max(0, userSyncDebounce-time.Since(last)))
			}
		case <-pending:
			pending = nil
			run()
		}
	}
}

// syncUsers runs one monitor and user sync and reports whether the users were
// applied.
func (r *runner) syncUsers(ctx context.Context) bool {
	log := logf.FromContext(ctx)
	if err := r.monitor.sync(ctx, r.applier); err != nil {
		log.Error(err, "Could not configure the ProxySQL monitor")
	}
	syncCtx, cancel := context.WithTimeout(ctx, userFetchTimeout+10*time.Second)
	defer cancel()
	if err := syncUsersOnce(syncCtx, r.users, r.currentServers(), r.applier); err != nil {
		log.Info("Could not sync pooler users, keeping the current ones", "error", err.Error())
		return false
	}
	r.health.markUsersApplied()
	return true
}

// Drain pauses ProxySQL so it accepts no new client connections, then waits
// until no backend connection is in use or timeout elapses. Errors are
// returned for logging only: a preStop hook must never hold up the shutdown.
func Drain(ctx context.Context, adminPassword string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	db, err := sql.Open("mysql", adminDSN(adminPassword))
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)
	// PAUSE fails when ProxySQL is already paused (spec.paused); drain anyway.
	pauseErr := (&admin.Applier{DB: db}).SetPaused(ctx, true)
	for {
		var used sql.NullInt64
		if err := db.QueryRowContext(ctx, "SELECT SUM(ConnUsed) FROM stats_mysql_connection_pool").Scan(&used); err != nil {
			return errors.Join(pauseErr, fmt.Errorf("reading the connection pool: %w", err))
		}
		if used.Int64 == 0 {
			return pauseErr
		}
		select {
		case <-ctx.Done():
			return errors.Join(pauseErr, fmt.Errorf("%d backend connections still in use after %s", used.Int64, timeout))
		case <-time.After(drainPollInterval):
		}
	}
}
