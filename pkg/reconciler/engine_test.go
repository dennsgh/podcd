package reconciler

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/podcd/podcd/pkg/config"
	"github.com/podcd/podcd/pkg/model"
	"github.com/podcd/podcd/pkg/renderer"
	"github.com/podcd/podcd/pkg/runtime"
	"github.com/podcd/podcd/pkg/secrets"
	"github.com/podcd/podcd/pkg/state"
)

// fakeRuntime stands in for podman so the engine's own behaviour - ordering,
// error handling, what gets recorded - can be tested without containers.
// The mutex matters only for the loop test, where the engine runs on its own
// goroutine while the test watches what it does.
type fakeRuntime struct {
	mu       sync.Mutex
	apps     map[string]model.ActualApp
	networks map[string]model.ActualNetwork

	applied  []string
	tried    int // Apply calls, failed ones included
	removed  []string
	restarts []string
	// networksApplied and networksRemoved record network actions in order.
	networksApplied []string
	networksRemoved []string

	imagePrunes int
	// logins records "server user pass" per Login call.
	logins   []string
	loginErr error

	applyErr   error
	restartErr error
	onApply    func() // called inside Apply, e.g. to cancel the reconcile
	inspectErr error
	removeErr  map[string]error
	unhealthy  map[string]bool
	healthErr  error
}

func newFakeRuntime() *fakeRuntime {
	return &fakeRuntime{apps: map[string]model.ActualApp{}, networks: map[string]model.ActualNetwork{}, unhealthy: map[string]bool{}}
}

func (f *fakeRuntime) Name() string                             { return "fake" }
func (f *fakeRuntime) Available(context.Context) (bool, string) { return true, "" }

func (f *fakeRuntime) Inspect(context.Context) (model.ActualState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.inspectErr != nil {
		return model.ActualState{}, f.inspectErr
	}
	apps := make(map[string]model.ActualApp, len(f.apps))
	for k, v := range f.apps {
		apps[k] = v
	}
	nets := make(map[string]model.ActualNetwork, len(f.networks))
	for k, v := range f.networks {
		nets[k] = v
	}
	return model.ActualState{Runtime: "fake", Apps: apps, Networks: nets}, nil
}

func (f *fakeRuntime) Apply(_ context.Context, app model.Application) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tried++
	if f.onApply != nil {
		f.onApply()
	}
	if f.applyErr != nil && !errors.Is(f.applyErr, runtime.ErrWarning) {
		return f.applyErr
	}
	f.applied = append(f.applied, app.Name)
	r := &renderer.Renderer{UnitDir: "/units", KubeDir: "/kube"}
	u, err := r.Render(app)
	if err != nil {
		return err
	}
	f.apps[app.Name] = model.ActualApp{
		Name: app.Name, Managed: true, UnitFile: u.Path,
		UnitFileHash: model.HashBytes(u.Content), UnitContent: u.Content, ManifestContent: u.Manifest,
		SpecHash: u.SpecHash, UnitState: model.UnitActive,
	}
	return f.applyErr // nil or a warning
}

func (f *fakeRuntime) Remove(_ context.Context, app string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.removeErr[app]; err != nil {
		return err
	}
	f.removed = append(f.removed, app)
	delete(f.apps, app)
	return nil
}

func (f *fakeRuntime) Restart(_ context.Context, app string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.restarts = append(f.restarts, app)
	cur := f.apps[app]
	cur.UnitState = model.UnitActive
	f.apps[app] = cur
	return f.restartErr
}

func (f *fakeRuntime) Health(_ context.Context, app model.Application) (model.Health, error) {
	if f.healthErr != nil {
		return model.Health{}, f.healthErr
	}
	if f.unhealthy[app.Name] {
		return model.Health{App: app.Name, Status: model.HealthUnhealthy, Message: "it is broken"}, nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.apps[app.Name].Containers { // as podman judges them: init containers may have exited
		if c.State != "running" && !model.IsInitContainer(app.InitContainers, c.Name) {
			return model.Health{App: app.Name, Status: model.HealthUnhealthy, Message: c.Name + " is " + c.State}, nil
		}
	}
	return model.Health{App: app.Name, Status: model.HealthHealthy}, nil
}

func (f *fakeRuntime) PruneImages(context.Context) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.imagePrunes++
	return 0, nil
}

func (f *fakeRuntime) Login(_ context.Context, server, user, pass string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.logins = append(f.logins, server+" "+user+" "+pass)
	return f.loginErr
}

func (f *fakeRuntime) prunes() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.imagePrunes
}

func (f *fakeRuntime) Logs(_ context.Context, app string, lines int) (string, error) {
	return fmt.Sprintf("%s:%d", app, lines), nil
}

func (f *fakeRuntime) ApplyNetwork(_ context.Context, net model.Network) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.networksApplied = append(f.networksApplied, net.Name)
	r := &renderer.Renderer{UnitDir: "/units", KubeDir: "/kube"}
	u, err := r.RenderNetwork(net)
	if err != nil {
		return err
	}
	f.networks[net.Name] = model.ActualNetwork{
		Name: net.Name, Managed: true, UnitFile: u.Path,
		UnitFileHash: model.HashBytes(u.Content), UnitContent: u.Content,
		SpecHash: u.SpecHash, UnitName: u.ServiceName, UnitState: model.UnitActive, Exists: true,
	}
	return nil
}

func (f *fakeRuntime) StartNetwork(ctx context.Context, net model.Network) error {
	return f.ApplyNetwork(ctx, net)
}

func (f *fakeRuntime) RemoveNetwork(_ context.Context, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.networksRemoved = append(f.networksRemoved, name)
	delete(f.networks, name)
	return nil
}

// onHost puts a previous version of each application on the host, running.
func (f *fakeRuntime) onHost(apps ...string) {
	for _, app := range apps {
		f.apps[app] = model.ActualApp{Name: app, Managed: true, UnitFile: "/units/podcd-" + app + ".kube", UnitFileHash: "previous",
			ManifestContent: []byte("kind: Pod\n"), UnitState: model.UnitActive}
	}
}

// appliedCount is safe to call while the engine is running on another goroutine.
func (f *fakeRuntime) appliedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.applied)
}

// newTestEngine wires an engine around the fake runtime and a real local Git
// repository, so the whole path from a commit to an applied change is exercised.
func newTestEngine(t *testing.T, rt *fakeRuntime, docs string) (*Engine, string) {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	repoDir := t.TempDir()
	writeRepo(t, repoDir, docs)

	cfg := config.DefaultAgentConfig()
	cfg.Host = "vm-1"
	cfg.StateDir = t.TempDir()
	cfg.UnitDir = filepath.Join(t.TempDir(), "units")
	cfg.Repository = config.RepositorySpec{Name: "infra", URL: repoDir, Revision: "main"}

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	e := &Engine{
		cfg:   cfg,
		rt:    rt,
		rend:  &renderer.Renderer{UnitDir: "/units", KubeDir: "/kube"},
		store: state.NewFileStore(cfg.StatePath()),
		log:   log,
	}
	e.ident.Host = "vm-1"
	repos, tokenRefs, valuesFiles := ReposFromConfig(cfg)
	e.source = &Source{Repos: repos, TokenRefs: tokenRefs, ValuesFiles: valuesFiles, Host: "vm-1", Secrets: secrets.Default("", ""), GitSecrets: secrets.ForGit("", "", nil), Log: log}
	return e, repoDir
}

func writeRepo(t *testing.T, dir, docs string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte(docs), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, ".git")); os.IsNotExist(err) {
		runGit(t, dir, "init", "--quiet", "--initial-branch=main")
		runGit(t, dir, "config", "user.email", "t@e.x")
		runGit(t, dir, "config", "user.name", "t")
	}
	runGit(t, dir, "add", "--all")
	runGit(t, dir, "commit", "--quiet", "-m", "update")
}

func runGit(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
}

const twoApps = `apiVersion: v1
kind: Pod
metadata:
  name: api
spec:
  containers:
    - name: api
      image: example.com/api@sha256:aaaa
---
apiVersion: v1
kind: Pod
metadata:
  name: web
spec:
  containers:
    - name: web
      image: example.com/web@sha256:bbbb
---
apiVersion: gitops.podcd.io/v1
kind: Host
metadata:
  name: vm-1
spec:
  applications: [api, web]
`

const oneApp = `apiVersion: v1
kind: Pod
metadata:
  name: api
spec:
  containers:
    - name: api
      image: example.com/api@sha256:aaaa
---
apiVersion: gitops.podcd.io/v1
kind: Host
metadata:
  name: vm-1
spec:
  applications: [api]
`

const appWithUnavailableExternalSecret = `apiVersion: external-secrets.io/v1beta1
kind: SecretStore
metadata: {name: host-env}
spec:
  provider:
    env: {}
---
apiVersion: external-secrets.io/v1beta1
kind: ExternalSecret
metadata: {name: unavailable}
spec:
  secretStoreRef: {name: host-env}
  target: {name: unavailable}
  data:
    - secretKey: token
      remoteRef: {key: PODCD_MISSING_EXTERNAL_SECRET}
---
apiVersion: v1
kind: Pod
metadata: {name: needs-secret}
spec:
  containers:
    - name: app
      image: example.com/needs-secret@sha256:aaaa
      envFrom:
        - secretRef: {name: unavailable}
---
apiVersion: v1
kind: Pod
metadata: {name: independent}
spec:
  containers:
    - name: app
      image: example.com/independent@sha256:bbbb
---
apiVersion: gitops.podcd.io/v1
kind: Host
metadata: {name: vm-1}
spec:
  applications: [needs-secret, independent]
`

func TestReconcileAppliesAndRecords(t *testing.T) {
	rt := newFakeRuntime()
	e, _ := newTestEngine(t, rt, twoApps)

	res, err := e.Reconcile(context.Background(), Options{})
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if strings.Join(rt.applied, ",") != "api,web" {
		t.Fatalf("applied %v, want api then web", rt.applied)
	}
	if len(res.Health) != 2 {
		t.Fatalf("every application should be probed, got %d", len(res.Health))
	}

	st, err := e.store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if st.LastSuccess == nil || st.LastFailure != nil {
		t.Fatalf("state should record one success and no failure: %+v", st)
	}
	if st.FailureCount != 0 {
		t.Errorf("failure count = %d", st.FailureCount)
	}
	if st.Applications["api"].Image != "example.com/api@sha256:aaaa" {
		t.Errorf("application record: %+v", st.Applications["api"])
	}
	if st.Applications["api"].Health != "healthy" {
		t.Errorf("health was not recorded: %+v", st.Applications["api"])
	}

	// Second run: nothing to do.
	again, err := e.Reconcile(context.Background(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if len(again.Applied) != 0 {
		t.Fatalf("the second reconcile was not a no-op: %+v", again.Applied)
	}
}

func TestReconcileAppliesIndependentAppsWhenSecretProvisioningFails(t *testing.T) {
	rt := newFakeRuntime()
	// A failed provision must not turn this existing app into a prune target.
	rt.apps["needs-secret"] = model.ActualApp{Name: "needs-secret", Managed: true}
	e, _ := newTestEngine(t, rt, appWithUnavailableExternalSecret)

	res, err := e.Reconcile(context.Background(), Options{SkipHealth: true})
	if err == nil || !strings.Contains(err.Error(), "needs-secret") {
		t.Fatalf("want the provisioning error for needs-secret, got %v", err)
	}
	if len(rt.applied) != 1 || rt.applied[0] != "independent" {
		t.Fatalf("applied = %v, want only independent", rt.applied)
	}
	if len(rt.removed) != 0 {
		t.Fatalf("a blocked app must not be pruned, removed = %v", rt.removed)
	}
	for _, action := range res.Plan.Actions {
		if action.App == "needs-secret" && action.Type == model.ActionDelete {
			t.Fatalf("blocked app was scheduled for deletion: %+v", action)
		}
	}
}

// Two unit files for one application refuse that application only: the others reconcile, and neither it nor
// a conflicting application Git no longer declares is touched.
func TestAConflictingUnitRefusesThatApplicationOnly(t *testing.T) {
	rt := newFakeRuntime()
	rt.apps["api"] = model.ActualApp{Name: "api", Managed: true, Conflict: "two unit files: a and b. Remove one"}
	rt.apps["gone"] = model.ActualApp{Name: "gone", Managed: true, Conflict: "two unit files: c and d. Remove one"}
	e, _ := newTestEngine(t, rt, twoApps)

	_, err := e.Reconcile(context.Background(), Options{SkipHealth: true})
	var refused *config.ProvisioningError
	if !errors.As(err, &refused) || len(refused.Applications) != 2 || !strings.Contains(err.Error(), `application "api": two unit files: a and b`) {
		t.Fatalf("want api and gone refused on their own, got %v", err)
	}
	if strings.Join(rt.applied, ",") != "web" || len(rt.removed) != 0 {
		t.Fatalf("applied %v removed %v, want web applied and nothing removed", rt.applied, rt.removed)
	}
}

// An application refused already (its secret) that also has conflicting unit files keeps both reasons.
func TestAConflictKeepsAnEarlierRefusal(t *testing.T) {
	rt := newFakeRuntime()
	rt.apps["needs-secret"] = model.ActualApp{Name: "needs-secret", Managed: true, Conflict: "two unit files: a and b. Remove one"}
	e, _ := newTestEngine(t, rt, appWithUnavailableExternalSecret)

	_, err := e.Reconcile(context.Background(), Options{SkipHealth: true})
	if err == nil || !strings.Contains(err.Error(), "two unit files") || !strings.Contains(err.Error(), `Secret "unavailable"`) {
		t.Fatalf("want both reasons for needs-secret, got %v", err)
	}
}

func TestReconcilePrunesWhatGitDropped(t *testing.T) {
	rt := newFakeRuntime()
	e, repoDir := newTestEngine(t, rt, twoApps)
	if _, err := e.Reconcile(context.Background(), Options{}); err != nil {
		t.Fatal(err)
	}

	writeRepo(t, repoDir, oneApp)
	res, err := e.Reconcile(context.Background(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(rt.removed, ",") != "web" {
		t.Fatalf("removed %v, want web", rt.removed)
	}
	if len(res.Applied) != 1 || res.Applied[0].Type != model.ActionDelete {
		t.Fatalf("want one delete, got %+v", res.Applied)
	}

	st, _ := e.store.Load()
	if _, ok := st.Applications["web"]; ok {
		t.Error("the removed application is still in the local state")
	}
}

func TestPruneCanBeDisabledPerRun(t *testing.T) {
	rt := newFakeRuntime()
	e, repoDir := newTestEngine(t, rt, twoApps)
	if _, err := e.Reconcile(context.Background(), Options{}); err != nil {
		t.Fatal(err)
	}

	writeRepo(t, repoDir, oneApp)
	off := false
	res, err := e.Reconcile(context.Background(), Options{Prune: &off})
	if err != nil {
		t.Fatal(err)
	}
	if len(rt.removed) != 0 {
		t.Fatalf("nothing should have been removed, got %v", rt.removed)
	}
	// The orphan is still reported, so it cannot be forgotten about.
	found := false
	for _, a := range res.Plan.Actions {
		if a.App == "web" && strings.Contains(a.Reason, "pruning disabled (extraneous)") {
			found = true
		}
	}
	if !found {
		t.Fatalf("the orphan was not reported: %+v", res.Plan.Actions)
	}
}

func TestUnhealthyApplicationFailsTheReconcile(t *testing.T) {
	rt := newFakeRuntime()
	rt.unhealthy["web"] = true
	e, _ := newTestEngine(t, rt, twoApps)

	_, err := e.Reconcile(context.Background(), Options{})
	if err == nil || !strings.Contains(err.Error(), "unhealthy") {
		t.Fatalf("an application that does not come up must fail the reconcile, got: %v", err)
	}

	st, _ := e.store.Load()
	if st.LastFailure == nil {
		t.Fatal("the failure was not recorded")
	}
	if st.FailureCount != 1 {
		t.Errorf("failure count = %d, want 1", st.FailureCount)
	}
	if st.Applications["web"].Health != "unhealthy" {
		t.Errorf("the unhealthy result was not recorded: %+v", st.Applications["web"])
	}
}

func TestApplyFailureIsRecordedAndStopsTheRun(t *testing.T) {
	rt := newFakeRuntime()
	rt.applyErr = errors.New("image pull failed")
	e, _ := newTestEngine(t, rt, twoApps)

	res, err := e.Reconcile(context.Background(), Options{})
	if err == nil || !strings.Contains(err.Error(), "image pull failed") {
		t.Fatalf("want the underlying failure, got: %v", err)
	}
	if len(res.Applied) != 0 {
		t.Fatalf("nothing succeeded, so nothing should be reported as applied: %+v", res.Applied)
	}
	st, _ := e.store.Load()
	if st.LastFailure == nil || !strings.Contains(st.LastFailure.Error, "image pull failed") {
		t.Fatalf("the failure was not recorded: %+v", st.LastFailure)
	}
}

// A version whose updates are rolled back is retried retryLimit times, then degraded: skipped without failing the
// pass, until Git changes it, it succeeds, or `podcd reconcile` tries it once more (#64).
func TestARolledBackVersionIsRetriedThenDegraded(t *testing.T) {
	rt := newFakeRuntime()
	rt.applyErr = fmt.Errorf("starting podcd-api.service: failed\nthe previous version runs again: %w", runtime.ErrRolledBack)
	e, repo := newTestEngine(t, rt, oneApp)
	rt.onHost("api") // a previous version: only an update rolls back
	e.cfg.RetryLimit = 1
	pass := func(opts Options, wantTried, wantAttempts int, wantErr, wantMetrics string) {
		t.Helper()
		_, err := e.Reconcile(context.Background(), opts)
		if wantErr == "" && err != nil || wantErr != "" && (err == nil || !strings.Contains(err.Error(), wantErr)) {
			t.Errorf("want error %q, got %v", wantErr, err)
		}
		if rt.tried != wantTried {
			t.Errorf("applies tried: %d, want %d", rt.tried, wantTried)
		}
		st, _ := e.store.Load()
		if o := st.Applications["api"].OutOfSync; o == nil && wantAttempts > 0 || o != nil && o.Attempts != wantAttempts {
			t.Errorf("out-of-sync record %+v, want %d attempts", o, wantAttempts)
		}
		var b strings.Builder
		if err := e.WriteMetrics(&b, "test"); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(b.String(), wantMetrics) {
			t.Errorf("metrics lack %q:\n%s", wantMetrics, b.String())
		}
	}
	const outOfSync, degraded, inSync = "out_of_sync{application=\"api\",reason=\"rolled_back\"} 1\n", "degraded{application=\"api\"} 1\n", "out_of_sync{application=\"api\",reason=\"rolled_back\"} 0\n"
	pass(Options{}, 1, 1, "applying api", outOfSync)
	pass(Options{}, 2, 2, "applying api", degraded) // the retry
	pass(Options{}, 2, 2, "", degraded)             // skipped, the pass does not fail
	if s, err := e.Status(context.Background()); err != nil || !slices.Equal(s.Degraded, []string{"api"}) || s.RetryLimit != 1 {
		t.Errorf("status: degraded %v, retryLimit %d, %v", s.Degraded, s.RetryLimit, err)
	}
	pass(Options{Manual: true}, 3, 3, "applying api", degraded)

	writeRepo(t, repo, strings.Replace(oneApp, "sha256:aaaa", "sha256:cccc", 1))
	pass(Options{}, 4, 1, "applying api", outOfSync) // a new version starts over

	rt.applyErr = errors.New("pulling example.com/api@sha256:cccc: manifest unknown")
	pass(Options{}, 5, 1, "manifest unknown", outOfSync) // nothing stopped: no attempt
	rt.applyErr = nil
	pass(Options{}, 6, 0, "", inSync)

	rt.applyErr = fmt.Errorf("failed: %w", runtime.ErrRolledBack)
	writeRepo(t, repo, oneApp)
	pass(Options{}, 7, 1, "applying api", outOfSync)
	writeRepo(t, repo, strings.Replace(oneApp, "applications: [api]", "applications: []", 1))
	off := false
	pass(Options{Prune: &off}, 7, 0, "", inSync) // left Git, kept by prune: false
}

// A unit file conflict refuses the application before any apply: no attempt, its out-of-sync record kept, and
// `podcd reconcile` does not try it either.
func TestARefusedApplicationIsNoAttempt(t *testing.T) {
	rt := newFakeRuntime()
	rt.applyErr = fmt.Errorf("failed: %w", runtime.ErrRolledBack)
	e, _ := newTestEngine(t, rt, oneApp)
	rt.onHost("api") // a previous version: only an update rolls back
	e.cfg.RetryLimit = 0
	_, _ = e.Reconcile(context.Background(), Options{}) // degraded at once
	cur := rt.apps["api"]
	cur.Conflict = "two unit files: a and b. Remove one"
	rt.apps["api"] = cur
	for _, opts := range []Options{{}, {Manual: true}} {
		_, err := e.Reconcile(context.Background(), opts)
		var refused *config.ProvisioningError
		if !errors.As(err, &refused) || refused.Applications["api"] == nil {
			t.Fatalf("manual %v: want api refused, got %v", opts.Manual, err)
		}
	}
	st, _ := e.store.Load()
	if o := st.Applications["api"].OutOfSync; rt.tried != 1 || o == nil || o.Attempts != 1 {
		t.Fatalf("applies tried %d, record %+v; want 1 and the record kept at 1 attempt", rt.tried, o)
	}
}

// A degraded application is tried once more when degradedRetryInterval has passed since its last attempt, as
// state.json records it (a restart keeps the timer); 0s never tries it.
func TestADegradedApplicationIsRetriedAfterTheInterval(t *testing.T) {
	rt := newFakeRuntime()
	rt.applyErr = fmt.Errorf("failed: %w", runtime.ErrRolledBack)
	e, _ := newTestEngine(t, rt, oneApp)
	rt.onHost("api") // a previous version: only an update rolls back
	e.cfg.RetryLimit, e.cfg.DegradedRetryInterval = 0, time.Hour
	pass := func(wantTried int) {
		t.Helper()
		_, _ = e.Reconcile(context.Background(), Options{})
		if rt.tried != wantTried {
			t.Errorf("applies tried: %d, want %d", rt.tried, wantTried)
		}
	}
	age := func(d time.Duration) { // the last attempt, d ago
		t.Helper()
		st, _ := e.store.Load()
		rec := st.Applications["api"]
		rec.OutOfSync.At = time.Now().Add(-d).UTC().Format(time.RFC3339)
		st.Applications["api"] = rec
		if err := e.store.Save(st); err != nil {
			t.Fatal(err)
		}
	}
	pass(1) // degraded at once: retryLimit 0
	age(59 * time.Minute)
	pass(1)
	age(61 * time.Minute)
	pass(2)
	pass(2) // the failed try restarted the interval
	e.cfg.DegradedRetryInterval = 0
	age(48 * time.Hour)
	pass(2)
}

// A degraded application's version on disk is still restarted when it goes down; Git's version is not tried.
func TestADegradedApplicationIsRestartedWhenItGoesDown(t *testing.T) {
	rt := newFakeRuntime()
	e, repo := newTestEngine(t, rt, oneApp)
	e.cfg.RetryLimit = 0
	if _, err := e.Reconcile(context.Background(), Options{}); err != nil {
		t.Fatal(err)
	}
	writeRepo(t, repo, strings.Replace(oneApp, "sha256:aaaa", "sha256:cccc", 1))
	rt.applyErr = fmt.Errorf("failed: %w", runtime.ErrRolledBack)
	_, _ = e.Reconcile(context.Background(), Options{}) // degraded at once
	cur := rt.apps["api"]
	cur.UnitState = model.UnitFailed
	rt.apps["api"] = cur
	if _, err := e.Reconcile(context.Background(), Options{}); err != nil {
		t.Fatal(err)
	}
	if rt.tried != 2 || !slices.Equal(rt.restarts, []string{"api"}) {
		t.Fatalf("applies tried %d, restarts %v; want 2 and the version on disk restarted", rt.tried, rt.restarts)
	}
}

// An update cut short (marker on disk) is applied even when degraded: the marker puts the previous version back.
func TestAnInterruptedUpdateIsNotSkippedAsDegraded(t *testing.T) {
	rt := newFakeRuntime()
	rt.applyErr = fmt.Errorf("failed: %w", runtime.ErrRolledBack)
	e, _ := newTestEngine(t, rt, oneApp)
	e.cfg.RetryLimit = 0
	_, _ = e.Reconcile(context.Background(), Options{}) // degraded at once
	rt.apps["api"] = model.ActualApp{Name: "api", Managed: true, UnitFileHash: model.InterruptedUpdate, UnitState: model.UnitInactive}
	rt.applyErr = nil
	if _, err := e.Reconcile(context.Background(), Options{}); err != nil || rt.tried != 2 {
		t.Fatalf("applies tried %d, %v; want the interrupted update applied", rt.tried, err)
	}
}

// The restart of an application Git dropped (pruning off) that puts back its interrupted update fails the pass but
// not the others; one with a warning (a marker moved aside) fails nothing.
func TestARestartOfADroppedApplicationBlocksNoOther(t *testing.T) {
	for _, c := range []struct {
		err  error
		fail bool
	}{{errors.New("restoring the version that an interrupted update of old replaced: injected"), true}, {fmt.Errorf("moved aside: %w", runtime.ErrWarning), false}} {
		rt := newFakeRuntime()
		rt.restartErr = c.err
		e, _ := newTestEngine(t, rt, oneApp)
		prune := false
		e.cfg.Prune = &prune
		rt.apps["old"] = model.ActualApp{Name: "old", Managed: true, UnitFileHash: model.InterruptedUpdate, UnitState: model.UnitInactive}
		_, err := e.Reconcile(context.Background(), Options{})
		if (err != nil) != c.fail || !slices.Equal(rt.restarts, []string{"old"}) || !slices.Equal(rt.applied, []string{"api"}) {
			t.Errorf("restart %v: got %v, restarts %v, applied %v; want api applied, the pass failed %v", c.err, err, rt.restarts, rt.applied, c.fail)
		}
	}
}

// An apply cancelled by a signal is no attempt: with retryLimit 0 an agent restart would degrade the version.
func TestACancelledApplyIsNoAttempt(t *testing.T) {
	rt := newFakeRuntime()
	rt.applyErr = fmt.Errorf("failed: %w", runtime.ErrRolledBack)
	e, _ := newTestEngine(t, rt, oneApp)
	e.cfg.RetryLimit = 0
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rt.onApply = cancel
	_, _ = e.Reconcile(ctx, Options{})
	if st, _ := e.store.Load(); st.Applications["api"].OutOfSync != nil {
		t.Fatalf("a cancelled apply was counted: %+v", st.Applications["api"].OutOfSync)
	}
}

// podcd reconcile tries every degraded application once more, not only up to the first rollback.
func TestAManualReconcileRetriesEveryDegradedApplication(t *testing.T) {
	rt := newFakeRuntime()
	rt.applyErr = fmt.Errorf("failed: %w", runtime.ErrRolledBack)
	e, _ := newTestEngine(t, rt, twoApps)
	rt.onHost("api", "web") // a previous version: only an update rolls back
	e.cfg.RetryLimit = 0
	_, _ = e.Reconcile(context.Background(), Options{}) // api degraded
	_, _ = e.Reconcile(context.Background(), Options{}) // web degraded
	_, err := e.Reconcile(context.Background(), Options{Manual: true})
	if rt.tried != 4 || err == nil || !strings.Contains(err.Error(), "applying api") || !strings.Contains(err.Error(), "applying web") {
		t.Fatalf("applies tried %d, %v; want both tried once more and both failures reported", rt.tried, err)
	}
}

// An out-of-sync record clears once its version is on disk: an apply that succeeded with a warning, or one whose
// record was not saved (agent killed after the apply).
func TestAnOutOfSyncRecordClearsOnceItsVersionIsOnDisk(t *testing.T) {
	degraded := func() (*Engine, *fakeRuntime) {
		rt := newFakeRuntime()
		rt.applyErr = fmt.Errorf("failed: %w", runtime.ErrRolledBack)
		e, _ := newTestEngine(t, rt, oneApp)
		e.cfg.RetryLimit = 0
		_, _ = e.Reconcile(context.Background(), Options{})
		return e, rt
	}
	cleared := func(e *Engine, opts Options, what string) {
		t.Helper()
		_, err := e.Reconcile(context.Background(), opts)
		if st, _ := e.store.Load(); err != nil || st.Applications["api"].OutOfSync != nil {
			t.Errorf("%s: %v, record %+v; want a pass that succeeds and no record", what, err, st.Applications["api"].OutOfSync)
		}
	}

	e, rt := degraded()
	rt.applyErr = fmt.Errorf("bad marker: %w", runtime.ErrWarning)
	cleared(e, Options{Manual: true}, "applied with a warning")

	e, rt = degraded()
	res, err := e.Plan(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	rt.applyErr = nil
	if err := rt.Apply(context.Background(), res.Desired.Applications[0]); err != nil { // on disk, record not saved
		t.Fatal(err)
	}
	cleared(e, Options{}, "on disk, record not saved")
	if rt.tried != 2 {
		t.Errorf("applies tried %d, want 2: an application up to date is not applied", rt.tried)
	}

	// Git's version on disk with a marker: an update cut short, not done.
	e, rt = degraded()
	st, _ := e.store.Load()
	rt.apps["api"] = model.ActualApp{Name: "api", Managed: true, SpecHash: st.Applications["api"].OutOfSync.SpecHash,
		UnitFileHash: model.InterruptedUpdate + "x", UnitState: model.UnitInactive}
	_, _ = e.Reconcile(context.Background(), Options{})
	if st, _ = e.store.Load(); st.Applications["api"].OutOfSync == nil || st.Applications["api"].OutOfSync.Attempts != 2 {
		t.Errorf("an update cut short cleared the record: %+v", st.Applications["api"].OutOfSync)
	}
}

// The switch to degraded is WARNed once per agent and version, also when a lowered retryLimit degrades an
// application on the first pass after a restart; later skips log at DEBUG.
func TestTheSwitchToDegradedIsWarnedOnce(t *testing.T) {
	rt := newFakeRuntime()
	rt.applyErr = fmt.Errorf("failed: %w", runtime.ErrRolledBack)
	e, _ := newTestEngine(t, rt, oneApp)
	var logs bytes.Buffer
	e.log = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	e.cfg.RetryLimit = 1
	warned := func(pass string, want int) {
		t.Helper()
		_, _ = e.Reconcile(context.Background(), Options{})
		if got := strings.Count(logs.String(), "level=WARN msg=\"application api is degraded"); got != want {
			t.Errorf("%s: %d degraded WARNs, want %d\n%s", pass, got, want, logs.String())
		}
	}
	warned("first rollback", 0)
	warned("second rollback", 1)
	warned("skipped", 1)
	if !strings.Contains(logs.String(), "level=DEBUG msg=\"application api is degraded") {
		t.Errorf("a skip after the WARN is not at DEBUG:\n%s", logs.String())
	}

	e.cfg.RetryLimit = 5
	warned("limit raised", 1)                   // third attempt, not degraded
	e.degradedLogged, e.cfg.RetryLimit = nil, 1 // a restart with a lowered limit
	warned("after the restart", 2)
}

// An application whose own resolution failed keeps its out-of-sync record: Git may still want that version.
func TestAProtectedApplicationKeepsItsOutOfSyncRecord(t *testing.T) {
	st := state.State{Applications: map[string]state.AppRecord{
		"api": {Name: "api", OutOfSync: &state.OutOfSync{SpecHash: "x"}},
		"web": {Name: "web", OutOfSync: &state.OutOfSync{SpecHash: "x"}},
	}}
	clearOutOfSync(&st, model.DesiredState{}, model.ActualState{}, map[string]bool{"api": true}, nil)
	if st.Applications["api"].OutOfSync == nil || st.Applications["web"].OutOfSync != nil {
		t.Fatalf("want api (protected) kept and web (left Git) cleared: %+v", st.Applications)
	}
}

// podcd plan reads the degraded set from state.json, as a pass does: no update, the restart of the version on disk,
// and why.
func TestPlanShowsADegradedApplication(t *testing.T) {
	rt := newFakeRuntime()
	e, repo := newTestEngine(t, rt, oneApp)
	e.cfg.RetryLimit = 0
	if _, err := e.Reconcile(context.Background(), Options{}); err != nil {
		t.Fatal(err)
	}
	writeRepo(t, repo, strings.Replace(oneApp, "sha256:aaaa", "sha256:cccc", 1))
	rt.applyErr = fmt.Errorf("failed: %w", runtime.ErrRolledBack)
	_, _ = e.Reconcile(context.Background(), Options{}) // degraded at once
	st, _ := e.store.Load()
	at, _ := time.Parse(time.RFC3339, st.Applications["api"].OutOfSync.At)
	next := "tries it again at " + at.Add(time.Hour).Local().Format("2006-01-02 15:04")
	for _, want := range []model.ActionType{model.ActionNoOp, model.ActionRestart} {
		res, err := e.Plan(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if a := res.Plan.Actions[0]; a.Type != want || !strings.Contains(a.Degraded, "failed 1 times") || !strings.Contains(a.Degraded, next) {
			t.Errorf("plan %+v, want %s and why it is degraded (%s)", a, want, next)
		}
		cur := rt.apps["api"]
		cur.UnitState = model.UnitFailed
		rt.apps["api"] = cur
	}
	writeRepo(t, repo, strings.Replace(oneApp, "sha256:aaaa", "sha256:dddd", 1))
	if res, err := e.Plan(context.Background()); err != nil || res.Plan.Actions[0].Type != model.ActionUpdate {
		t.Errorf("a new commit is planned as an update: %+v, %v", res.Plan.Actions, err)
	}
}

func TestDryRunChangesNothing(t *testing.T) {
	rt := newFakeRuntime()
	e, _ := newTestEngine(t, rt, twoApps)

	res, err := e.Reconcile(context.Background(), Options{DryRun: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Plan.Changes()) != 2 {
		t.Fatalf("the plan should still describe the work: %+v", res.Plan.Actions)
	}
	if len(rt.applied) != 0 || len(rt.removed) != 0 {
		t.Fatalf("a dry run touched the host: applied=%v removed=%v", rt.applied, rt.removed)
	}
}

func TestReconcileRefusesToRunTwiceAtOnce(t *testing.T) {
	rt := newFakeRuntime()
	e, _ := newTestEngine(t, rt, twoApps)

	lock, err := Acquire(e.cfg.LockPath())
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Release()

	if _, err := e.Reconcile(context.Background(), Options{}); err == nil ||
		!strings.Contains(err.Error(), "another pass or podcd command") {
		t.Fatalf("a second reconcile must refuse to start, got: %v", err)
	}
}

// The reconcile lock and the checkout lock are released however a plan or reconcile ends.
func TestLocksAreReleasedWhateverTheOutcome(t *testing.T) {
	rt := newFakeRuntime()
	e, repoDir := newTestEngine(t, rt, twoApps)
	e.source.LockPath = filepath.Join(e.cfg.ReposDir(), ".lock")
	ctx := context.Background()
	requireFree := func(outcome string) {
		t.Helper()
		for _, path := range []string{e.cfg.LockPath(), e.source.LockPath} {
			lock, err := Acquire(path)
			if err != nil {
				t.Fatalf("after %s: %s is still held: %v", outcome, path, err)
			}
			_ = lock.Release()
		}
	}
	if _, err := e.Plan(ctx); err != nil {
		t.Fatal(err)
	}
	requireFree("a plan")
	if _, err := e.Reconcile(ctx, Options{}); err != nil {
		t.Fatal(err)
	}
	requireFree("a reconcile")
	rt.applyErr = errors.New("apply failed")
	writeRepo(t, repoDir, strings.Replace(twoApps, "sha256:aaaa", "sha256:bbbb", 1))
	if _, err := e.Reconcile(ctx, Options{}); err == nil {
		t.Fatal("the apply should fail")
	}
	requireFree("a failed apply")
	rt.applyErr = nil
	writeRepo(t, repoDir, strings.Replace(twoApps, "image:", "imagee:", 1))
	if _, err := e.Reconcile(ctx, Options{}); err == nil {
		t.Fatal("a bad commit should fail")
	}
	requireFree("a bad commit")
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	_, _ = e.Reconcile(cancelled, Options{})
	requireFree("a cancelled reconcile")
}

func TestBrokenConfigDoesNotTouchTheHost(t *testing.T) {
	rt := newFakeRuntime()
	e, repoDir := newTestEngine(t, rt, twoApps)
	if _, err := e.Reconcile(context.Background(), Options{}); err != nil {
		t.Fatal(err)
	}
	before := len(rt.applied)

	// A misspelled field: the whole commit is rejected, and the host is left
	writeRepo(t, repoDir, strings.Replace(twoApps, "image:", "imagee:", 1))
	if _, err := e.Reconcile(context.Background(), Options{}); err == nil {
		t.Fatal("a bad commit must fail the reconcile")
	}
	if len(rt.applied) != before || len(rt.removed) != 0 {
		t.Fatalf("a bad commit changed the host: applied=%v removed=%v", rt.applied, rt.removed)
	}
}

func TestNewEngineRestrictsTheStateDirToTheAgentUser(t *testing.T) {
	cfg := config.DefaultAgentConfig()
	cfg.Host = "h"
	cfg.StateDir = filepath.Join(t.TempDir(), "state")
	if err := os.Mkdir(cfg.StateDir, 0o755); err != nil { // as an older podcd left it
		t.Fatal(err)
	}
	if _, err := NewEngine(cfg, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(cfg.StateDir)
	if err != nil || fi.Mode().Perm() != 0o700 {
		t.Fatalf("stateDir holds resolved secrets and must be 0700: %v %v", fi.Mode().Perm(), err)
	}
}

func TestReconcileLogsInBeforeApplyingAndOnlyAgainWhenCredentialsChange(t *testing.T) {
	rt := newFakeRuntime()
	e, _ := newTestEngine(t, rt, oneApp)
	e.cfg.Registries = []config.RegistryAuth{{Server: "registry.example.com", Username: "robot", Password: "env:PODCD_TEST_REG_PASS"}}
	t.Setenv("PODCD_TEST_REG_PASS", "one")
	ctx := context.Background()

	rt.loginErr = errors.New("unauthorized")
	if _, err := e.Reconcile(ctx, Options{}); err == nil || len(rt.applied) != 0 {
		t.Fatalf("a failed login must stop the reconcile before anything is applied: err=%v applied=%v", err, rt.applied)
	}
	rt.loginErr = nil

	for range 2 {
		if _, err := e.Reconcile(ctx, Options{}); err != nil {
			t.Fatal(err)
		}
	}
	if len(rt.applied) != 1 {
		t.Fatalf("applied %v", rt.applied)
	}
	// The failed attempt, then one success; the steady state does not log in again.
	if strings.Join(rt.logins, ",") != "registry.example.com robot one,registry.example.com robot one" {
		t.Fatalf("logins %q", rt.logins)
	}

	t.Setenv("PODCD_TEST_REG_PASS", "two")
	if _, err := e.Reconcile(ctx, Options{}); err != nil {
		t.Fatal(err)
	}
	if got := rt.logins[len(rt.logins)-1]; len(rt.logins) != 3 || got != "registry.example.com robot two" {
		t.Fatalf("a rotated password must log in again: %q", rt.logins)
	}
}

const appWithPullSecrets = `apiVersion: v1
kind: Secret
metadata: {name: default-pull}
stringData: {username: robot, password: from-git}
---
apiVersion: v1
kind: Secret
metadata: {name: other-pull}
stringData: {username: robot, password: different}
---
apiVersion: v1
kind: Pod
metadata: {name: api}
spec:
  containers:
    - name: api
      image: registry.example.com/api@sha256:aaaa
---
apiVersion: gitops.podcd.io/v1
kind: Host
metadata: {name: vm-1}
spec:
  applications: [api]
`

func TestReconcileLogsInWithTheSecretRefAndRefusesConflictingPullSecrets(t *testing.T) {
	rt := newFakeRuntime()
	e, repo := newTestEngine(t, rt, appWithPullSecrets)
	e.cfg.Registries = []config.RegistryAuth{{Server: "registry.example.com", SecretRef: "default-pull"}}
	ctx := context.Background()

	if _, err := e.Reconcile(ctx, Options{}); err != nil {
		t.Fatal(err)
	}
	if strings.Join(rt.logins, ",") != "registry.example.com robot from-git" {
		t.Fatalf("logins %q", rt.logins)
	}

	// A pod naming different credentials for the same registry cannot share the one login.
	writeRepo(t, repo, strings.Replace(appWithPullSecrets, "spec:\n  containers:", "spec:\n  imagePullSecrets: [{name: other-pull}]\n  containers:", 1))
	if _, err := e.Reconcile(ctx, Options{}); err == nil || !strings.Contains(err.Error(), "two different credentials") {
		t.Fatalf("want a conflict, got %v", err)
	}
}

// An update that keeps the spec hash (a manifest edited by hand) rolls back to the same spec hash on disk: the record
// stays, so the version degrades instead of being retried every pass.
func TestARolledBackUpdateAtTheSameSpecHashIsCounted(t *testing.T) {
	rt := newFakeRuntime()
	e, _ := newTestEngine(t, rt, oneApp)
	e.cfg.RetryLimit = 0
	if _, err := e.Reconcile(context.Background(), Options{}); err != nil {
		t.Fatal(err)
	}
	cur := rt.apps["api"]
	cur.UnitFileHash = "manifest-drift:" + cur.UnitFileHash
	rt.apps["api"] = cur
	rt.applyErr = fmt.Errorf("failed: %w", runtime.ErrRolledBack)
	_, _ = e.Reconcile(context.Background(), Options{}) // degraded at once
	if _, err := e.Reconcile(context.Background(), Options{}); err != nil || rt.tried != 2 {
		t.Fatalf("applies tried %d, %v; want 2 and the degraded version skipped", rt.tried, err)
	}
}

// A degraded application's health is judged by its version on disk: an init container only it has may have exited.
func TestADegradedApplicationsHealthIsJudgedByItsVersionOnDisk(t *testing.T) {
	rt := newFakeRuntime()
	rt.applyErr = fmt.Errorf("failed: %w", runtime.ErrRolledBack)
	e, _ := newTestEngine(t, rt, oneApp)
	e.cfg.RetryLimit = 0
	rt.apps["api"] = model.ActualApp{Name: "api", Managed: true, UnitFile: "/units/podcd-api.kube", UnitFileHash: "previous", UnitState: model.UnitActive,
		ManifestContent: []byte("kind: Pod\nspec:\n  initContainers:\n    - name: setup\n  containers:\n    - name: api\n"),
		Containers:      []model.ContainerStatus{{Name: "api-setup", State: "exited"}, {Name: "api-api", State: "running"}}}
	_, _ = e.Reconcile(context.Background(), Options{}) // degraded at once
	if _, err := e.Reconcile(context.Background(), Options{}); err != nil {
		t.Fatalf("a pass over the degraded version: %v", err)
	}
	if hs, err := e.Health(context.Background()); err != nil || len(hs) != 1 || !hs[0].OK() {
		t.Fatalf("health %+v, %v; want api healthy", hs, err)
	}
}

// A record cleared and the same version degraded again is WARNed again.
func TestASecondDegradationIsWarnedAgain(t *testing.T) {
	rt := newFakeRuntime()
	rt.applyErr = fmt.Errorf("failed: %w", runtime.ErrRolledBack)
	e, repo := newTestEngine(t, rt, oneApp)
	rt.onHost("api") // a previous version: only an update rolls back
	var logs bytes.Buffer
	e.log = slog.New(slog.NewTextHandler(&logs, nil))
	e.cfg.RetryLimit = 0
	_, _ = e.Reconcile(context.Background(), Options{}) // degraded at once
	writeRepo(t, repo, strings.Replace(oneApp, "sha256:aaaa", "sha256:cccc", 1))
	rt.applyErr = errors.New("pulling example.com/api@sha256:cccc: manifest unknown")
	_, _ = e.Reconcile(context.Background(), Options{}) // record cleared: Git wants another version
	writeRepo(t, repo, oneApp)
	rt.applyErr = fmt.Errorf("failed: %w", runtime.ErrRolledBack)
	_, _ = e.Reconcile(context.Background(), Options{}) // degraded again
	if got := strings.Count(logs.String(), "level=WARN msg=\"application api is degraded"); got != 2 {
		t.Fatalf("%d degraded WARNs, want 2\n%s", got, logs.String())
	}
}

// A degraded application tried once more and rolled back again still gets the pass's health check.
func TestHealthIsCheckedAfterARetriedRollback(t *testing.T) {
	rt := newFakeRuntime()
	rt.applyErr = fmt.Errorf("failed: %w", runtime.ErrRolledBack)
	e, _ := newTestEngine(t, rt, twoApps)
	rt.onHost("api", "web")
	e.cfg.RetryLimit = 0
	_, _ = e.Reconcile(context.Background(), Options{}) // api degraded
	_, _ = e.Reconcile(context.Background(), Options{}) // web degraded
	rt.unhealthy["web"] = true
	res, err := e.Reconcile(context.Background(), Options{Manual: true})
	if len(res.Health) != 2 || err == nil || !strings.Contains(err.Error(), "applying api") || !strings.Contains(err.Error(), "unhealthy after reconcile: web") {
		t.Fatalf("health %+v, %v; want both checked and the rollbacks and web reported", res.Health, err)
	}
}

// podcd plan WARNs when state.json cannot be read, as a pass does: the degraded set it shows comes from there.
func TestPlanWarnsWhenStateCannotBeRead(t *testing.T) {
	rt := newFakeRuntime()
	e, _ := newTestEngine(t, rt, oneApp)
	var logs bytes.Buffer
	e.log = slog.New(slog.NewTextHandler(&logs, nil))
	if err := os.WriteFile(e.cfg.StatePath(), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Plan(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "level=WARN msg=\"could not read local state\"") {
		t.Fatalf("no WARN:\n%s", logs.String())
	}
}
