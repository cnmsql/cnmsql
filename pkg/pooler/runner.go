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
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql" // database/sql driver for the admin interface
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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
	// minMajor is the oldest supported ProxySQL major version (design 046 §7).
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
	tls     TLSPaths
	health  *health
	applier *admin.Applier
	users   UserSource
	monitor *monitorSync
	uptime  uptimeWatch

	// syncNow asks the user loop for an early sync.
	syncNow chan struct{}
	// reapply asks the watch loop to apply the Pooler again.
	reapply chan struct{}
	// tlsReloadPending is set when the datadir certificate copies changed and
	// PROXYSQL RELOAD TLS has not succeeded since. Used by the user loop only.
	tlsReloadPending bool
	// userSyncFailure is the last user sync error logged. Used by the user
	// loop only.
	userSyncFailure repeatedError

	mu      sync.Mutex
	servers []v1alpha1.PoolerServer
	// paused is the PROXYSQL PAUSE state last applied; a fresh ProxySQL runs.
	paused bool
}

func newRunner(opts RunOptions) *runner {
	return &runner{
		opts:    opts,
		tls:     tlsPathsIn(opts.SecretsDir),
		health:  newHealth(func() bool { return listeningOn("/proc/net", mainPort) }),
		monitor: &monitorSync{dir: filepath.Join(opts.SecretsDir, monitorSubdir)},
		syncNow: make(chan struct{}, 1),
		reapply: make(chan struct{}, 1),
	}
}

// Run writes proxysql.cnf, supervises proxysql as a child, applies the
// routing from the pod's Pooler, syncs users from the Cluster and serves the
// health endpoints. It returns nil once ctx is cancelled and the child exited.
// It returns an error, so the container restarts, when the child exits on its
// own or when the admin interface or the Pooler watch cannot be set up.
func Run(ctx context.Context, opts RunOptions) error {
	log := logf.FromContext(ctx).WithValues("pooler", opts.PoolerName, "namespace", opts.Namespace, "pod", opts.PodName)
	ctx = logf.IntoContext(ctx, log)
	if opts.SecretsDir == "" {
		opts.SecretsDir = DefaultSecretsDir
	}
	if opts.SyncPeriod <= 0 {
		opts.SyncPeriod = 30 * time.Second
	}
	r := newRunner(opts)
	r.users = newHTTPUserSource(r.tls)

	adminPassword, err := readSecretFile(filepath.Join(opts.SecretsDir, "admin", "password"))
	if err != nil {
		return err
	}
	monitor, err := readMonitorConfig(r.monitor.dir)
	if err != nil {
		return err
	}
	cfgPath, err := writeConfig(opts.ConfigDir, renderConfig(adminPassword, monitor.Username, monitor.Password, r.tls))
	if err != nil {
		return err
	}
	if err := prepareDataDir(opts.DataDir, r.tls); err != nil {
		return err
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

	// --exit-on-error: ProxySQL must never restart a crashed worker in place,
	// which would come back without the runtime state this manager applied.
	// The process exits instead, Run returns and the container restarts.
	child := exec.Command("proxysql", "--foreground", "--exit-on-error", "-c", cfgPath, "-D", opts.DataDir)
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
	workErr := make(chan error, 1)
	go func() { workErr <- r.work(workCtx, adminPassword) }()

	stopChild := func() {
		cancelWork()
		log.Info("Stopping ProxySQL")
		_ = child.Process.Signal(syscall.SIGTERM)
		<-exited
	}
	for {
		select {
		case err := <-exited:
			cancelWork()
			if err == nil {
				err = errors.New("exited with status 0")
			}
			return fmt.Errorf("proxysql exited: %w", err)
		case err := <-workErr:
			if err == nil {
				// Unsupported version: the pod stays unready, the child runs.
				workErr = nil
				continue
			}
			stopChild()
			return err
		case <-ctx.Done():
			stopChild()
			return nil
		}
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
	_, err := syncFrontendTLS(tls, dataDir)
	return err
}

// work connects to the admin interface, checks the version, then applies the
// Pooler and runs the user loop until ctx is done. It returns nil when ctx is
// done or the version is unsupported (the pod then stays unready with the
// reason), and an error for any setup failure, which restarts the container.
func (r *runner) work(ctx context.Context, adminPassword string) error {
	log := logf.FromContext(ctx)
	db, err := sql.Open("mysql", adminDSN(adminPassword))
	if err != nil {
		return fmt.Errorf("opening the ProxySQL admin interface: %w", err)
	}
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(2)
	r.applier = &admin.Applier{DB: db}

	if !waitForAdmin(ctx, db) {
		return nil
	}
	major, minor, patch, err := r.applier.Version(ctx)
	if err != nil {
		return err
	}
	if major < minMajor {
		msg := fmt.Sprintf("ProxySQL %d.%d.%d is below the supported minimum %d.0", major, minor, patch, minMajor)
		log.Info("Refused to go ready on an unsupported ProxySQL version", "version",
			fmt.Sprintf("%d.%d.%d", major, minor, patch), "minimum", fmt.Sprintf("%d.0", minMajor))
		r.health.setUnsupported(msg)
		return nil
	}

	if err := r.watchPooler(ctx); err != nil && ctx.Err() == nil {
		return fmt.Errorf("watching the Pooler: %w", err)
	}
	return nil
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
	cacheErr := make(chan error, 1)
	go func() { cacheErr <- c.Start(ctx) }()
	if !c.WaitForCacheSync(ctx) {
		return errors.New("pooler cache did not sync")
	}
	notify()

	key := types.NamespacedName{Namespace: r.opts.Namespace, Name: r.opts.PoolerName}
	var retry <-chan time.Time
	var lastAnnotation string
	userLoopStarted, waitingLogged := false, false
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-cacheErr:
			if err == nil {
				err = errors.New("pooler cache stopped")
			}
			return err
		case <-changed:
		case <-r.reapply:
		case <-retry:
		}
		retry = nil
		p := &v1alpha1.Pooler{}
		if err := c.Get(ctx, key, p); err != nil {
			if apierrors.IsNotFound(err) {
				// The informer reports its creation; nothing to retry.
				if !waitingLogged {
					log.Info("Waiting for the Pooler to exist")
					waitingLogged = true
				}
				continue
			}
			log.Info("Could not read the Pooler", "error", err.Error())
			retry = time.After(routingRetryDelay)
			continue
		}
		waitingLogged = false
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
	if err := r.applier.ApplyRules(ctx, p.SplitEnabled()); err != nil {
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
	r.mu.Lock()
	paused := r.paused
	r.mu.Unlock()
	if p.Spec.Paused != paused {
		if err := r.applier.SetPaused(ctx, p.Spec.Paused); err != nil {
			return err
		}
		r.mu.Lock()
		r.paused = p.Spec.Paused
		r.mu.Unlock()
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

// userLoop runs the periodic sync: monitor account and users at start, every
// SyncPeriod, and on request.
func (r *runner) userLoop(ctx context.Context) {
	syncScheduler{
		period:   r.opts.SyncPeriod,
		debounce: userSyncDebounce,
		retry:    userRetryDelay,
		requests: r.syncNow,
		sync:     func() bool { return r.syncUsers(ctx) },
	}.run(ctx)
}

// uptimeWatch detects a ProxySQL restart from its uptime going backwards.
type uptimeWatch struct {
	last int64
	seen bool
}

// restarted records uptime and reports whether it went backwards since the
// previous reading.
func (u *uptimeWatch) restarted(uptime int64) bool {
	back := u.seen && uptime < u.last
	u.last, u.seen = uptime, true
	return back
}

// forgetAppliedState drops everything cached about what ProxySQL runs, after
// a restart of the ProxySQL process wiped its runtime state: the pod goes
// unready, the watch loop applies the Pooler again and the next monitor sync
// re-applies the monitor Secret.
func (r *runner) forgetAppliedState() {
	r.health.reset()
	r.monitor.applied = nil
	r.mu.Lock()
	r.paused = false
	r.mu.Unlock()
	select {
	case r.reapply <- struct{}{}:
	default:
	}
}

// checkRestart compares ProxySQL's uptime with the previous tick and resets
// the cached state when it went backwards.
func (r *runner) checkRestart(ctx context.Context) {
	uptime, err := r.applier.Uptime(ctx)
	if err != nil {
		logf.FromContext(ctx).Info("Could not read the ProxySQL uptime", "error", err.Error())
		return
	}
	if r.uptime.restarted(uptime) {
		logf.FromContext(ctx).Info("Detected a ProxySQL restart, applying the state again", "uptime", uptime)
		r.forgetAppliedState()
	}
}

// reloadTLS copies a rotated client-facing certificate or CA into the datadir
// and makes ProxySQL reload it. The backend certificate (ssl_p2s_*) is read
// by ProxySQL from the mounted files directly.
func (r *runner) reloadTLS(ctx context.Context) {
	log := logf.FromContext(ctx)
	changed, err := syncFrontendTLS(r.tls, r.opts.DataDir)
	if err != nil {
		log.Error(err, "Could not copy the pooler certificate")
		return
	}
	if !changed && !r.tlsReloadPending {
		return
	}
	r.tlsReloadPending = true
	if err := r.applier.ReloadTLS(ctx); err != nil {
		log.Error(err, "Could not reload the ProxySQL certificate")
		return
	}
	r.tlsReloadPending = false
	log.Info("Reloaded the ProxySQL certificate")
}

// syncUsers runs one restart check, certificate check, monitor sync and user
// sync, and reports whether the users were applied.
func (r *runner) syncUsers(ctx context.Context) bool {
	log := logf.FromContext(ctx)
	r.checkRestart(ctx)
	r.reloadTLS(ctx)
	if err := r.monitor.sync(ctx, r.applier); err != nil {
		log.Error(err, "Could not configure the ProxySQL monitor")
	}
	syncCtx, cancel := context.WithTimeout(ctx, userFetchTimeout+10*time.Second)
	defer cancel()
	if err := syncUsersOnce(syncCtx, r.users, r.currentServers(), r.applier); err != nil {
		if r.userSyncFailure.failed(err) {
			log.Info("Could not sync pooler users, keeping the current ones", "error", err.Error())
		}
		return false
	}
	if r.userSyncFailure.recovered() {
		log.Info("Synced pooler users again")
	}
	r.health.markUsersApplied()
	return true
}

// repeatedError tracks a failure that a loop retries, so it is logged when it
// starts or changes, not on every retry. Without it, a Cluster with no primary
// logged the same user sync error every 5 seconds.
type repeatedError struct {
	last string
}

// failed records err and reports whether it differs from the last one.
func (e *repeatedError) failed(err error) bool {
	msg := err.Error()
	if msg == e.last {
		return false
	}
	e.last = msg
	return true
}

// recovered clears the failure and reports whether there was one.
func (e *repeatedError) recovered() bool {
	had := e.last != ""
	e.last = ""
	return had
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
