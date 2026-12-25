// Package reconciler is the agent: it loads the desired state, observes the
// host, plans, applies, checks health and records what happened.
package reconciler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/podcd/podcd/internal/subprocess"
	"github.com/podcd/podcd/pkg/config"
	"github.com/podcd/podcd/pkg/identity"
	"github.com/podcd/podcd/pkg/model"
	"github.com/podcd/podcd/pkg/planner"
	"github.com/podcd/podcd/pkg/renderer"
	"github.com/podcd/podcd/pkg/runtime"
	"github.com/podcd/podcd/pkg/runtime/docker"
	"github.com/podcd/podcd/pkg/runtime/podman"
	"github.com/podcd/podcd/pkg/secrets"
	"github.com/podcd/podcd/pkg/state"
)

// healthWaiter is implemented by runtimes that can wait for an application to become healthy after a change.
type healthWaiter interface {
	WaitHealthy(ctx context.Context, app model.Application) model.Health
}

// Engine is shared by the agent loop and the CLI, so plan and reconcile agree.
type Engine struct {
	cfg    config.AgentConfig
	ident  identity.Identity
	rt     runtime.Runtime
	rend   *renderer.Renderer
	store  state.Store
	source *Source
	log    *slog.Logger

	// logins maps a registry to the credentials last logged in with.
	logins map[string]model.RegistryLogin
	// degradedLogged maps an application to the version a degraded WARN was logged for.
	degradedLogged map[string]string
	// stores keeps SecretStore fetchers across reconciles, so a Vault login lasts its token's lifetime.
	stores *storeCache
}

// Close ends the Vault logins the engine holds, its SecretStores' and agent.yaml's own, together and within
// revokeTimeout. Call it once the engine is no longer used.
func (e *Engine) Close() {
	var wg sync.WaitGroup
	if e.stores != nil {
		wg.Go(e.stores.close)
	}
	if e.source != nil && e.source.Secrets != nil {
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(context.Background(), revokeTimeout)
			defer cancel()
			logRevokeFailure(e.log, "agent.yaml", e.source.Secrets.Revoke(ctx)) // best effort: a token left behind expires with its TTL
		})
	}
	wg.Wait()
}

// NewEngine builds an engine from the agent configuration.
func NewEngine(cfg config.AgentConfig, log *slog.Logger) (*Engine, error) {
	if log == nil {
		log = slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	ident, err := identity.Resolve(cfg.Host)
	if err != nil {
		return nil, err
	}
	// stateDir holds resolved secrets (played manifests, docker's mounted
	// secret files, which must stay readable by container users): agent user only.
	if err := os.MkdirAll(cfg.StateDir, 0o700); err != nil {
		return nil, fmt.Errorf("creating %s: %w", cfg.StateDir, err)
	}
	if err := os.Chmod(cfg.StateDir, 0o700); err != nil {
		log.Warn("could not restrict the state directory to the agent user", "path", cfg.StateDir, "error", err)
	}

	var rt runtime.Runtime
	var rend *renderer.Renderer
	switch cfg.Runtime {
	case "podman":
		p := podman.New(podman.Options{UnitDir: cfg.UnitDir, KubeDir: cfg.KubeDir()})
		rt, rend = p, p.Renderer()
	case "docker":
		// Docker's records must not go where Quadlet would pick them up.
		d := docker.New(docker.Options{UnitDir: cfg.DockerDir(), KubeDir: cfg.KubeDir()})
		rt, rend = d, d.Renderer()
	default:
		return nil, fmt.Errorf("runtime %q is not implemented; use podman or docker", cfg.Runtime)
	}

	e := &Engine{
		cfg:    cfg,
		ident:  ident,
		rt:     rt,
		rend:   rend,
		store:  state.NewFileStore(cfg.StatePath()),
		log:    log,
		stores: newStoreCache(),
	}
	e.stores.log = log
	repos, tokenRefs, valuesFiles := ReposFromConfig(cfg)
	agentSecrets, err := agentSecrets(cfg)
	if err != nil {
		return nil, err
	}
	e.source = &Source{
		Repos:       repos,
		TokenRefs:   tokenRefs,
		SSHKeyRefs:  map[string]string{},
		KeyDir:      cfg.StateDir,
		ValuesFiles: valuesFiles,
		LockPath:    filepath.Join(cfg.ReposDir(), ".lock"),
		Host:        ident.Host,
		Secrets:     agentSecrets,
		GitSecrets:  gitSecrets(cfg, tokenRefs),
		Log:         log,
	}
	if a := cfg.Repository.Auth; a != nil && a.SSHKey != "" {
		e.source.SSHKeyRefs[cfg.Repository.Name] = a.SSHKey
	}
	return e, nil
}

// agentSecrets resolves the references in agent.yaml: env: and file:, and vault: when agent.yaml has a
// vault block, which logs in with its own env: or file: references.
func agentSecrets(cfg config.AgentConfig) (*secrets.Resolver, error) {
	base := secrets.Default(cfg.SecretsDir, cfg.EnvFile)
	v := cfg.Vault
	if v == nil {
		return base, nil
	}
	vp, err := secrets.NewVaultProvider(secrets.VaultOptions{
		Address:   v.Server,
		Namespace: v.Namespace,
		CACert:    v.CACert,
		RoleID:    func(ctx context.Context) (string, error) { return base.Resolve(ctx, v.AppRole.RoleID) },
		SecretID:  func(ctx context.Context) (string, error) { return base.Resolve(ctx, v.AppRole.SecretID) },
	})
	if err != nil {
		return nil, err
	}
	return secrets.NewResolver(secrets.EnvProvider{File: cfg.EnvFile}, secrets.FileProvider{Root: cfg.SecretsDir}, vp), nil
}

// Config returns the agent configuration in use.
func (e *Engine) Config() config.AgentConfig { return e.cfg }

// Identity returns the resolved host identity.
func (e *Engine) Identity() identity.Identity { return e.ident }

// Runtime returns the container runtime in use.
func (e *Engine) Runtime() runtime.Runtime { return e.rt }

// Store returns the local metadata store.
func (e *Engine) Store() state.Store { return e.store }

// Options controls one reconcile.
type Options struct {
	// DryRun plans without changing anything.
	DryRun bool
	// Prune overrides the configured prune policy when non-nil.
	Prune *bool
	// SkipHealth skips the post-apply health wait. Used by `podcd plan`.
	SkipHealth bool
	// Manual is a reconcile asked for by hand (`podcd reconcile`): degraded applications are tried once more.
	Manual bool
}

// Result is everything one reconcile learned and did.
type Result struct {
	Desired model.DesiredState
	Actual  model.ActualState
	Plan    model.Plan
	Applied []model.Action
	Health  []model.Health
	Offline []string
	Started time.Time
	Elapsed time.Duration
}

// desiredState fetches Git and compiles it for this host. Revisions are
// returned even on failure, for the failure record.
func (e *Engine) desiredState(ctx context.Context) (model.DesiredState, []string, map[string]string, map[string]bool, error) {
	index, values, revisions, offline, err := e.source.LoadIndex(ctx)
	if err != nil {
		return model.DesiredState{}, offline, revisions, nil, err
	}
	prov := NewProvisioner(index, e.source.GitSecrets)
	if e.stores != nil { // nil in an engine built without NewEngine
		e.stores.retain(index.SecretStores)
		prov.stores = e.stores
	}
	desired, err := index.Resolve(ctx, config.ResolveOptions{
		Host:      e.source.Host,
		Secrets:   prov,
		Revisions: revisions,
		Values:    values,
	})
	var failed *config.ProvisioningError
	if err != nil && !errors.As(err, &failed) {
		return model.DesiredState{}, offline, revisions, nil, err
	}
	for _, w := range desired.Warnings {
		e.log.Warn(w)
	}
	// A pod the host's policy refuses is left as it is on the host; the others reconcile.
	if refused := checkPodPolicy(e.cfg, desired.Applications); len(refused) > 0 {
		if failed == nil {
			failed = &config.ProvisioningError{Applications: map[string]error{}}
		}
		maps.Copy(failed.Applications, refused)
		desired.Applications = slices.DeleteFunc(desired.Applications, func(a model.Application) bool { return refused[a.Name] != nil })
	}
	logins, loginErr := e.registryLogins(ctx, index, prov)
	if loginErr != nil {
		return model.DesiredState{}, offline, revisions, nil, loginErr
	}
	desired.Logins = logins
	if failed == nil {
		return desired, offline, revisions, nil, nil
	}
	protected := make(map[string]bool, len(failed.Applications))
	for app := range failed.Applications {
		protected[app] = true
	}
	return desired, offline, revisions, protected, failed
}

// refuseConflicts refuses, as the pod policy does, an application whose unit files on the host conflict or are not
// podcd's, and every application that joins a network whose unit files do; the others reconcile. Nothing refused is
// pruned. A network is held, left as it is, while something podcd may not stop is on it: a refused or foreign
// application, a container that is not podcd's, or an application that runs with no version on disk to start again.
// Held: a network Git changes, so that it would be recreated, with every application of Git on it refused too, but
// one with no runnable version, whose update goes first; and, when pruning, a network Git dropped that such a container is
// attached to. A network of Git that needs the subnet of a network anything is on is held as well: the network in use
// stays, with what runs on it. A foreign application is protected:
// no network it uses is removed. An application Git dropped while pruning is off counts as foreign once any
// interrupted update of it is put back.
func refuseConflicts(desired *model.DesiredState, actual model.ActualState, rend *renderer.Renderer, prune bool, protected map[string]bool, err error) (map[string]bool, error) {
	inGit := map[string]bool{}
	for _, app := range desired.Applications {
		inGit[app.Name] = true
	}
	foreign := func(name string) bool {
		a := actual.Apps[name]
		return !a.Managed || !prune && !inGit[name] && !strings.HasPrefix(a.UnitFileHash, model.InterruptedUpdate)
	}
	refused := map[string]error{}
	for name, a := range actual.Apps {
		if a.Conflict != "" {
			refused[name] = errors.New(a.Conflict)
		}
	}
	for _, app := range desired.Applications {
		if a, ok := actual.Apps[app.Name]; ok && !a.Managed && a.Conflict == "" {
			refused[app.Name] = errors.Join(refused[app.Name], adoptionConflict(a))
		}
		for _, n := range app.Networks {
			if c := actual.Networks[n].Conflict; c != "" {
				refused[app.Name] = errors.Join(refused[app.Name], fmt.Errorf("network %q: %s", n, c))
			} else if net, ok := actual.Networks[n]; ok && !net.Managed {
				refused[app.Name] = errors.Join(refused[app.Name], fmt.Errorf("network %q: %w", n, foreignUnit(net.UnitFile)))
			}
		}
	}
	// Podcd's, running, its manifest empty or gone: nothing starts it again after a stop but its own update.
	unrunnable := func(name string) bool {
		a := actual.Apps[name]
		return a.Managed && len(a.Containers) > 0 && len(a.ManifestContent) == 0
	}
	// What podcd may not stop on a network, each with its next step: the refused and foreign applications that use it,
	// the containers on it that are not podcd's, and the applications a stop would leave down.
	waits := map[string]string{} // an application refused only for a held network: that network
	users := func(network string) string {
		var names, why []string
		for _, name := range actual.Names() {
			if waits[name] == "" && (refused[name] != nil || foreign(name)) && planner.UsedBy(network, actual, map[string]bool{name: true}) {
				names = append(names, name)
			}
		}
		if len(names) > 0 {
			why = append(why, fmt.Sprintf("refused or foreign application %s uses it, so podcd waits until it leaves", strings.Join(names, ", ")))
		}
		if c := actual.Networks[network].Attached; len(c) > 0 {
			why = append(why, runtime.AttachedReason(c))
		}
		for _, name := range actual.Names() {
			if waits[name] != "" && planner.UsedBy(network, actual, map[string]bool{name: true}) {
				why = append(why, waitsFor(name, waits[name]))
			} else if unrunnable(name) && !slices.Contains(names, name) && planner.UsedBy(network, actual, map[string]bool{name: true}) {
				why = append(why, fmt.Sprintf("%q runs with no runnable version on disk, so podcd updates it first", name))
			}
		}
		return strings.Join(why, "; ")
	}
	wanted := map[string]bool{}
	for _, n := range desired.Networks {
		wanted[n.Name] = true
	}
	held := map[string]error{} // why a network is left as it is
	hold := func(network, why string) { held[network] = heldError(network, why) }
	for changed := true; changed; {
		changed = false
		for _, n := range desired.Networks {
			cur := actual.Networks[n.Name]
			u, rerr := rend.RenderNetwork(n)
			switch {
			case held[n.Name] != nil:
				continue
			case cur.UnitFile != "" && rerr == nil && (cur.UnitFileHash != model.HashBytes(u.Content) || planner.SubnetDiffers(cur, n)) && users(n.Name) != "":
				hold(n.Name, mustRecreate+users(n.Name))
			case cur.UnitFile != "" && cur.Exists && cur.RecreateFailed != "":
				// The same recreate again would stop what runs on it again. A network that is gone is created.
				hold(n.Name, cur.RecreateFailed)
			default:
				// A network in use never hands its subnet over: what runs on it could not go back to it.
				for _, m := range actual.NetworkNames() {
					if m != n.Name && !wanted[m] && n.Subnet != "" && planner.OnDiskSubnet(actual.Networks[m].UnitContent) == n.Subnet && consumers(m, actual) != "" {
						hold(n.Name, subnetKept(n, m, consumers(m, actual)))
						break
					}
				}
			}
			if held[n.Name] == nil {
				continue
			}
			for _, app := range desired.Applications {
				// One with no runnable version is updated on the network as it is: that clears its hold.
				if slices.Contains(app.Networks, n.Name) && (cur.UnitFile == "" || !unrunnable(app.Name)) {
					if refused[app.Name] == nil {
						changed, waits[app.Name] = true, n.Name
					}
					refused[app.Name] = errors.Join(refused[app.Name], held[n.Name])
				}
			}
		}
	}
	// A network Git dropped is not removed under a foreign application or a container that is not podcd's, and says so.
	for _, m := range actual.NetworkNames() {
		cur := actual.Networks[m]
		if !prune || wanted[m] || !cur.Managed || cur.Conflict != "" {
			continue
		}
		var apps, why []string
		for _, name := range actual.Names() {
			if foreign(name) && refused[name] == nil && planner.UsedBy(m, actual, map[string]bool{name: true}) {
				apps = append(apps, name)
			}
		}
		if len(apps) > 0 {
			why = append(why, fmt.Sprintf("foreign application %s uses it, so podcd waits until it leaves", strings.Join(apps, ", ")))
		}
		if len(cur.Attached) > 0 {
			why = append(why, runtime.AttachedReason(cur.Attached))
		}
		if len(why) > 0 {
			hold(m, gitDropped+strings.Join(why, "; "))
		}
	}
	// Untouched, its marker kept: the version the marker holds goes back once the refusal is cleared. A marker that
	// cannot be read holds none.
	for name, why := range refused {
		switch a := actual.Apps[name]; {
		case !strings.HasPrefix(a.UnitFileHash, model.InterruptedUpdate):
		case len(a.PreviousUnit) > 0:
			refused[name] = errors.Join(why, errors.New("recovery pending: podcd restores the interrupted update's previous version once this is cleared"))
		case a.Managed:
			refused[name] = errors.Join(why, errors.New("its update marker cannot be read. Once this is cleared, podcd moves the marker aside as .bad and applies Git's version"))
		}
	}
	for name, a := range actual.Apps {
		if !a.Managed && refused[name] == nil {
			if protected == nil {
				protected = map[string]bool{}
			}
			protected[name] = true
		}
	}
	// Held even when no application of Git is left on it: it says why on its own.
	desired.Networks = slices.DeleteFunc(desired.Networks, func(n model.Network) bool { return held[n.Name] != nil })
	if len(refused) == 0 && len(held) == 0 {
		return protected, err
	}
	err = withHolds(err, refused, held)
	desired.Applications = slices.DeleteFunc(desired.Applications, func(a model.Application) bool { return refused[a.Name] != nil })
	desired.Networks = slices.DeleteFunc(desired.Networks, func(n model.Network) bool {
		cur, ok := actual.Networks[n.Name]
		return cur.Conflict != "" || ok && !cur.Managed
	})
	if protected == nil {
		protected = map[string]bool{}
	}
	for app := range refused {
		protected[app] = true
	}
	return protected, err
}

// The start of a hold's reason. A hold reads the same whether the pass finds it before its first action or later.
const (
	mustRecreate = "it must be recreated, but "
	gitDropped   = "Git dropped it, but "
)

func heldError(network, why string) error {
	return fmt.Errorf("network %q is held: %s", network, why)
}

func waitsFor(app, network string) string {
	return fmt.Sprintf("application %q on it waits for network %q, which is held", app, network)
}

func subnetKept(n model.Network, by, consumers string) string {
	return fmt.Sprintf("it needs subnet %s, which network %q keeps while %s; give %q another subnet", n.Subnet, by, consumers, n.Name)
}

// consumers names everything on a network: the applications of any class whose unit names it, and the containers that
// are not podcd's.
func consumers(network string, actual model.ActualState) string {
	var apps, why []string
	for _, name := range actual.Names() {
		if planner.UsedBy(network, actual, map[string]bool{name: true}) {
			apps = append(apps, strconv.Quote(name))
		}
	}
	if len(apps) > 0 {
		why = append(why, strings.Join(apps, ", ")+" "+map[bool]string{true: "uses", false: "use"}[len(apps) == 1]+" it")
	}
	if c := actual.Networks[network].Attached; len(c) > 0 {
		why = append(why, attachedTo(c))
	}
	return strings.Join(why, " and ")
}

// withHolds adds refused applications and held networks to what the pass already refuses.
func withHolds(err error, refused, held map[string]error) error {
	var failed *config.ProvisioningError
	if !errors.As(err, &failed) {
		failed = &config.ProvisioningError{Applications: map[string]error{}}
	}
	for app, why := range refused {
		failed.Applications[app] = errors.Join(failed.Applications[app], why) // keep a secret or policy refusal
	}
	if len(held) > 0 && failed.Networks == nil {
		failed.Networks = map[string]error{}
	}
	maps.Copy(failed.Networks, held)
	return failed
}

// adoptionConflict: Git names an application podcd's ownership of is not established.
func adoptionConflict(a model.ActualApp) error {
	if a.Unverified() {
		return errors.New("adoption conflict: " + a.WhyNotVerified() + "; podcd does not apply Git's version over it")
	}
	return fmt.Errorf("adoption conflict: %w", foreignUnit(a.UnitFile))
}

// heldNetworks maps the networks left as they are to why.
func heldNetworks(err error) map[string]string {
	var failed *config.ProvisioningError
	if !errors.As(err, &failed) {
		return nil
	}
	out := map[string]string{}
	for n, why := range failed.Networks {
		out[n] = strings.TrimPrefix(why.Error(), fmt.Sprintf("network %q is held: ", n))
	}
	return out
}

func foreignUnit(path string) error {
	return fmt.Errorf("unit %s exists but is not managed by podcd; remove it by hand or restore its podcd header before reconciling", path)
}

// Plan returns what would change, changing nothing.
func (e *Engine) Plan(ctx context.Context) (Result, error) {
	var res Result
	res.Started = time.Now()

	// As in Reconcile: applications that failed on their own are left out and not pruned, and the plan for
	// the others is returned with the error.
	desired, offline, _, protected, resolveErr := e.desiredState(ctx)
	if resolveErr != nil && len(protected) == 0 {
		return res, resolveErr
	}
	res.Offline = offline
	res.Desired = desired

	actual, err := e.rt.Inspect(ctx)
	if err != nil {
		return res, err
	}
	res.Actual = actual
	// As Reconcile plans it, from state.json read without the lock; nothing is saved.
	st, err := e.store.Load()
	if err != nil {
		e.log.Warn("could not read local state", "error", err)
	}
	e.failedRecreates(&st, desired, actual, false)
	protected, resolveErr = refuseConflicts(&desired, actual, e.rend, e.prune(nil), protected, resolveErr)
	res.Desired = desired

	clearOutOfSync(&st, desired, actual, protected, e.rend)
	plan, err := planner.Build(desired, actual, e.rend, planner.Options{Prune: e.prune(nil), Protected: protected, Degraded: e.degraded(st, actual, false), Held: heldNetworks(resolveErr)})
	if err != nil {
		return res, err
	}
	res.Plan = plan
	res.Elapsed = time.Since(res.Started)
	return res, resolveErr
}

// Reconcile makes the host match Git and checks health, under the reconcile lock.
func (e *Engine) Reconcile(ctx context.Context, opts Options) (Result, error) {
	started := time.Now()
	res := Result{Started: started}

	lock, err := Acquire(e.cfg.LockPath())
	if err != nil {
		return res, err
	}
	defer lock.Release()

	st, err := e.store.Load()
	if err != nil {
		e.log.Warn("could not read local state", "error", err)
	}
	st.Host = e.ident.Host
	st.MachineID = e.ident.MachineID

	desired, offline, revisions, protected, resolveErr := e.desiredState(ctx)
	if resolveErr != nil && len(protected) == 0 {
		e.recordFailure(&st, started, offline, revisions, resolveErr)
		return res, resolveErr
	}
	res.Offline = offline
	res.Desired = desired

	actual, err := e.rt.Inspect(ctx)
	if err != nil {
		e.recordFailure(&st, started, offline, desired.Revisions, err)
		return res, err
	}
	res.Actual = actual
	e.failedRecreates(&st, desired, actual, opts.Manual)
	protected, resolveErr = refuseConflicts(&desired, actual, e.rend, e.prune(opts.Prune), protected, resolveErr)
	res.Desired = desired

	clearOutOfSync(&st, desired, actual, protected, e.rend)
	for app := range e.degradedLogged { // record gone: a later degradation is WARNed again
		if st.Applications[app].OutOfSync == nil {
			delete(e.degradedLogged, app)
		}
	}
	degraded := e.degraded(st, actual, opts.Manual)
	for _, app := range slices.Sorted(maps.Keys(degraded)) {
		e.logDegraded(app, *st.Applications[app].OutOfSync)
	}
	plan, err := planner.Build(desired, actual, e.rend, planner.Options{Prune: e.prune(opts.Prune), Protected: protected, Degraded: degraded, Held: heldNetworks(resolveErr)})
	if err != nil {
		e.recordFailure(&st, started, offline, desired.Revisions, err)
		return res, err
	}
	res.Plan = plan

	if opts.DryRun {
		res.Elapsed = time.Since(started)
		return res, nil
	}

	// For podcd status: a network a pass keeps is listed there with why, whether or not the pass fails.
	st.Retained = map[string]string{}
	for _, a := range plan.Actions {
		if a.Kind == model.KindNetwork && a.Type == model.ActionNoOp && a.Reason != "up to date" {
			st.Retained[a.App] = a.Reason
		}
	}

	if err := e.login(ctx, desired); err != nil {
		e.recordFailure(&st, started, offline, desired.Revisions, err)
		return res, err
	}

	late := newLateHolds(desired, actual, plan, e.log)
	applied, retried, applyErr := e.apply(ctx, plan, desired, late, &st)
	res.Applied = applied
	if len(late.networks) > 0 {
		resolveErr = withHolds(resolveErr, late.apps, late.networks)
		for n, why := range heldNetworks(resolveErr) {
			st.Retained[n] = "held: " + why
		}
		// As for an early hold, an application that waits is not probed, unless this pass touched it.
		desired.Applications = slices.DeleteFunc(slices.Clone(desired.Applications), func(a model.Application) bool {
			return late.apps[a.Name] != nil && !slices.ContainsFunc(applied, func(x model.Action) bool { return x.Kind == model.KindApplication && x.App == a.Name })
		})
	}
	if applyErr != nil {
		applyErr = errors.Join(retried, applyErr, resolveErr) // what is refused or held stays in the pass error
		e.recordFailure(&st, started, offline, desired.Revisions, applyErr)
		return res, applyErr
	}

	if !opts.SkipHealth {
		health, unhealthy := e.checkHealth(ctx, desired, actual, applied, &st)
		res.Health = health
		if unhealthy != nil {
			unhealthy = errors.Join(retried, unhealthy, resolveErr)
			e.recordFailure(&st, started, offline, desired.Revisions, unhealthy)
			return res, unhealthy
		}
	}
	if err := errors.Join(retried, resolveErr); err != nil {
		e.recordFailure(&st, started, offline, desired.Revisions, err)
		return res, err
	}

	res.Elapsed = time.Since(started)
	e.recordSuccess(&st, started, offline, desired.Revisions, applied, res.Elapsed)
	return res, nil
}

// registryLogins resolves the agent.yaml registries: username and password
// through the agent's references, secretRef through the provisioner the pods use.
func (e *Engine) registryLogins(ctx context.Context, index *config.Index, prov *Provisioner) ([]model.RegistryLogin, error) {
	var logins []model.RegistryLogin
	for _, reg := range e.cfg.Registries {
		if reg.SecretRef == "" {
			user, field := reg.Username, "username"
			var err error
			if secrets.IsReference(user) {
				user, err = e.source.Secrets.Resolve(ctx, user)
			}
			var pass string
			if err == nil {
				field = "password"
				pass, err = e.source.Secrets.Resolve(ctx, reg.Password)
			}
			// Vault down: keep the login already made, as the repository keeps its commit.
			if last, ok := e.logins[reg.Server]; ok && errors.Is(err, secrets.ErrUnreachable) {
				// The error stays out of the log: it comes from resolving a password.
				e.log.Warn("vault unreachable, keeping the existing registry login", "server", reg.Server, "field", field)
				logins = append(logins, last)
				continue
			}
			if err != nil {
				return nil, fmt.Errorf("registry %s %s: %w", reg.Server, field, err)
			}
			logins = append(logins, model.RegistryLogin{Server: reg.Server, Username: user, Password: pass})
			continue
		}
		sec, ok, err := prov.ProvisionSecret(ctx, reg.SecretRef)
		if err != nil {
			return nil, fmt.Errorf("registry %s: Secret %q: %w", reg.Server, reg.SecretRef, err)
		}
		if !ok {
			doc, found := index.Secrets[reg.SecretRef]
			if !found {
				return nil, fmt.Errorf("registry %s: no ExternalSecret provisions Secret %q and no Secret of that name is in Git", reg.Server, reg.SecretRef)
			}
			sec = doc.Spec
		}
		found, err := config.PullLogins(sec, []string{reg.Server})
		if err != nil {
			return nil, fmt.Errorf("registry %s: Secret %q: %w", reg.Server, reg.SecretRef, err)
		}
		n := len(logins)
		for _, l := range found {
			if l.Server == reg.Server {
				logins = append(logins, l)
			}
		}
		if len(logins) == n {
			return nil, fmt.Errorf("registry %s: Secret %q has no credentials for it", reg.Server, reg.SecretRef)
		}
	}
	return logins, nil
}

// login logs in to every registry the agent config and the pods' imagePullSecrets
// name, skipping those whose credentials have not changed since this engine last
// did, so a steady state costs no registry round trip.
// a manual logout goes unnoticed until the credentials change or the agent restarts.
func (e *Engine) login(ctx context.Context, desired model.DesiredState) error {
	logins := slices.Clone(desired.Logins)
	for _, app := range desired.Applications {
		logins = append(logins, app.Logins...)
	}
	want := map[string]model.RegistryLogin{}
	for _, l := range logins {
		if prev, ok := want[l.Server]; ok && prev != l {
			return fmt.Errorf("registry %s has two different credentials; the agent user holds one login per registry, so agent.yaml and imagePullSecrets must agree", l.Server)
		}
		want[l.Server] = l
	}
	for _, server := range slices.Sorted(maps.Keys(want)) {
		l := want[server]
		if prev, ok := e.logins[server]; ok && prev == l {
			continue
		}
		if err := e.rt.Login(ctx, server, l.Username, l.Password); err != nil {
			return err
		}
		if e.logins == nil {
			e.logins = map[string]model.RegistryLogin{}
		}
		e.logins[server] = l
		e.log.Info("logged in to registry", "server", server, "username", l.Username)
	}
	return nil
}

// apply executes the plan, one action at a time, loudly. retried joins the rollbacks of degraded applications tried
// once more (podcd reconcile, degradedRetryInterval), the failed restarts and the failed recoveries of interrupted
// updates: each is tried, and they alone do not stop the pass. An application whose recovery failed does nothing more
// this pass; one whose restart failed still gets Git's version, and once that runs the restart is no failure. A network
// change that fails stays pending: the pass goes on and fails with it, and an application joining that network keeps
// its version. A network the runtime holds goes to late. The first other failure ends the pass.
func (e *Engine) apply(ctx context.Context, plan model.Plan, desired model.DesiredState, late *lateHolds, st *state.State) (applied []model.Action, retried, err error) {
	rev := desired.RevisionString()
	var retries, dropped, pending []error // pending: network changes that failed, and what waits for them
	recovering, failedNets, lostNets := map[string]bool{}, map[string]bool{}, map[string]bool{}
	waiting := map[string]bool{} // applications whose update waits for a network: they stay on the networks they are on
	stopped := map[string]bool{} // networks a recreate was tried on, whether or not it failed: it may have taken them down
	restarted := map[string]bool{}
	failedRestarts := map[string]error{} // by application, until Git's version of it runs
	defer func() {
		for _, app := range slices.Sorted(maps.Keys(failedRestarts)) {
			dropped = append(dropped, failedRestarts[app])
		}
		retried = errors.Join(append(retries, dropped...)...)
		err = errors.Join(append(pending, err)...)
	}()

	for _, action := range plan.Actions {
		if action.Type == model.ActionNoOp {
			continue
		}
		if err := ctx.Err(); err != nil {
			return applied, nil, err
		}
		if recovering[action.App] && action.Kind != model.KindNetwork {
			continue
		}

		// An application joining a network whose change failed keeps its version; restarts still bring back the
		// versions on disk the change stopped.
		if a := action.Application; a != nil && action.Type != model.ActionRestart {
			if i := slices.IndexFunc(a.ManagedNetworks, func(n string) bool { return failedNets[n] }); i >= 0 {
				pending = append(pending, fmt.Errorf("application %q waits for network %q", action.App, a.ManagedNetworks[i]))
				waiting[action.App] = true
			}
			if waiting[action.App] || late.apps[action.App] != nil {
				waiting[action.App] = true
				// One a recreate stopped, with no restart planned (its last update was cut short), comes back as it was,
				// not on Git's version. One that was down before the pass stays down: no recreate stopped it.
				down := slices.Contains([]model.UnitState{model.UnitInactive, model.UnitFailed, model.UnitMissing}, late.actual.Apps[action.App].UnitState)
				nets := slices.DeleteFunc(slices.Sorted(maps.Keys(stopped)), func(n string) bool { return !planner.UsedBy(n, late.actual, map[string]bool{action.App: true}) })
				if down || restarted[action.App] || len(nets) == 0 {
					continue
				}
				action.Type, action.Reason, action.Details = model.ActionRestart, "network "+strings.Join(nets, ", ")+" is recreated", nil
			}
		}
		// Nothing is started on a network that is gone. The reason is the planner's, for a restart after a recreate.
		// Nothing is restarted for networks that are all held: nothing stopped it.
		if reason, ok := strings.CutPrefix(action.Reason, "network "); ok && action.Type == model.ActionRestart && action.Kind != model.KindNetwork {
			nets := strings.Split(strings.TrimSuffix(reason, " is recreated"), ", ")
			if slices.ContainsFunc(nets, func(n string) bool { return lostNets[n] }) {
				restarted[action.App] = true // no second try
				pending = append(pending, fmt.Errorf("application %q is down: a network it runs on is gone. The next pass creates the network again", action.App))
				continue
			}
			if !slices.ContainsFunc(nets, func(n string) bool { return late.networks[n] == nil }) {
				continue
			}
		}
		if action.Kind == model.KindNetwork {
			if late.networks[action.App] != nil {
				continue // held since the pass held another network
			}
			late.start(action.App)
			// A late delete waits on updates moving off the network; one that rolled back or was not put back is
			// still on it.
			if action.Type == model.ActionDelete && (len(retries) > 0 || len(recovering) > 0) {
				e.log.Info("keeping the network: an update in this pass rolled back, or podcd could not restore an application's previous version", "network", action.App)
				continue
			}
			if apps := planner.Users(action.App, late.actual, waiting); action.Type == model.ActionDelete && len(apps) > 0 {
				e.log.Info("keeping the network: the update that leaves it waits for another network", "network", action.App, "apps", strings.Join(apps, ", "))
				st.Retained[action.App] = planner.StillUsed(apps) // as a pass that finds the hold at its start plans it
				continue
			}
			err := e.applyNetwork(ctx, action)
			var held *runtime.NetworkHeldError
			if errors.As(err, &held) {
				why := mustRecreate + held.Why()
				if action.Type == model.ActionDelete {
					why = gitDropped + held.Why()
				}
				if held.Err != nil {
					why += "; podcd tries again on the next pass"
				}
				late.attached(action.App, held.Containers)
				late.hold(action.App, why)
				continue
			}
			if action.Type == model.ActionUpdate {
				stopped[action.App] = true
			}
			if err != nil {
				if ctx.Err() != nil {
					return applied, nil, err
				}
				failedNets[action.App] = true
				if action.Type == model.ActionUpdate { // a recreate: held from the next pass on
					if st.Networks == nil {
						st.Networks = map[string]state.NetworkRecord{}
					}
					st.Networks[action.App] = state.NetworkRecord{UnitHash: networkUnitHash(e.rend, action.Network), Error: err.Error(), At: time.Now().UTC().Format(time.RFC3339)}
					lostNets[action.App] = errors.Is(err, runtime.ErrNetworkLost)
				}
				pending = append(pending, fmt.Errorf("network %q stays pending: %w", action.App, err))
				continue
			}
			delete(st.Networks, action.App)
			applied = append(applied, action)
			continue
		}

		switch action.Type {
		case model.ActionDelete:
			e.log.Warn("removing application", "app", action.App, "reason", action.Reason)
			if err := e.rt.Remove(ctx, action.App); err != nil {
				return applied, nil, fmt.Errorf("removing %s: %w", action.App, err)
			}
			st.Forget(action.App)

		case model.ActionCreate, model.ActionUpdate:
			e.log.Info(string(action.Type)+" application", "app", action.App, "reason", action.Reason,
				"image", action.Application.Image)
			for _, d := range action.Details {
				e.log.Debug("change", "app", action.App, "detail", d)
			}
			retry := Degraded(st.Applications[action.App], e.cfg.RetryLimit)
			err := e.rt.Apply(ctx, *action.Application)
			if errors.Is(err, runtime.ErrWarning) { // applied: the note alone fails nothing
				e.log.Warn("applied with a warning", "app", action.App, "warning", err)
				err = nil
			}
			if err != nil {
				// A cancelled apply (SIGTERM, SIGINT) says nothing about the version: no attempt. A degraded
				// application's retry counts whatever the failure, so the next waits degradedRetryInterval.
				rolledBack := errors.Is(err, runtime.ErrRolledBack)
				if (rolledBack || retry) && ctx.Err() == nil {
					hash := action.Application.SpecHash()
					n := st.RecordRolledBack(*action.Application, rev, err, time.Now())
					msg := "update failed, the previous version runs again"
					if !rolledBack {
						msg = "update failed"
					}
					e.log.Warn(msg, "app", action.App, "revision", rev, "spec", model.ShortRev(hash), "attempt", n, "retryLimit", e.cfg.RetryLimit)
					if n > e.cfg.RetryLimit {
						e.logDegraded(action.App, *st.Applications[action.App].OutOfSync)
					}
					if retry {
						retries = append(retries, fmt.Errorf("applying %s: %w", action.App, err))
						continue
					}
				}
				if errors.Is(err, runtime.ErrRecovery) && ctx.Err() == nil { // this application stops, the others go on
					recovering[action.App] = true
					dropped = append(dropped, fmt.Errorf("applying %s: %w", action.App, err))
					continue
				}
				return applied, nil, fmt.Errorf("applying %s: %w", action.App, err)
			}
			st.RecordApplied(*action.Application, rev, time.Now())
			delete(failedRestarts, action.App)

		case model.ActionRestart:
			e.log.Info("restarting application", "app", action.App, "reason", action.Reason)
			restarted[action.App] = true
			err := e.rt.Restart(ctx, action.App)
			if errors.Is(err, runtime.ErrWarning) {
				e.log.Warn("restarted with a warning", "app", action.App, "warning", err)
				err = nil
			}
			if err != nil {
				err = fmt.Errorf("restarting %s: %w", action.App, err)
				if ctx.Err() != nil {
					return applied, nil, err
				}
				e.log.Error("could not restart application", "app", action.App, "error", err)
				if action.Application == nil || errors.Is(err, runtime.ErrRecovery) {
					recovering[action.App] = errors.Is(err, runtime.ErrRecovery)
				}
				failedRestarts[action.App] = err
				continue // the others go on
			}
		}
		applied = append(applied, action)
	}
	return applied, nil, nil
}

// degraded maps the applications whose version is skipped this pass (retries used up, no retry due, not by hand) to
// why, for the plan. The planner still restarts the version on disk. An update cut short is never skipped: its marker
// puts the previous version back first.
func (e *Engine) degraded(st state.State, actual model.ActualState, manual bool) map[string]string {
	out := map[string]string{}
	for name, rec := range st.Applications {
		interrupted := strings.HasPrefix(actual.Apps[name].UnitFileHash, model.InterruptedUpdate)
		if o := rec.OutOfSync; Degraded(rec, e.cfg.RetryLimit) && !manual && !e.degradedRetryDue(o) && !interrupted {
			next := "on a new commit"
			if at, err := time.Parse(time.RFC3339, o.At); err == nil && e.cfg.DegradedRetryInterval > 0 {
				next = "at " + at.Add(e.cfg.DegradedRetryInterval).Local().Format("2006-01-02 15:04") + " or on a new commit"
			}
			out[name] = fmt.Sprintf("version %s failed %d times and the previous version runs. podcd tries it again %s. podcd reconcile tries it now",
				model.ShortRev(o.SpecHash), o.Attempts, next)
		}
	}
	return out
}

// failedRecreates marks each network whose recreate to this version of Git failed and is not due again: it is held,
// not stopped and removed on every pass. It is due after degradedRetryInterval, on a change of it in Git, or on
// podcd reconcile. Records of other versions are dropped.
func (e *Engine) failedRecreates(st *state.State, desired model.DesiredState, actual model.ActualState, manual bool) {
	wanted := map[string]string{}
	for _, n := range desired.Networks {
		if u, err := e.rend.RenderNetwork(n); err == nil {
			wanted[n.Name] = model.HashBytes(u.Content)
		}
	}
	for name, rec := range st.Networks {
		at, err := time.Parse(time.RFC3339, rec.At)
		if wanted[name] != rec.UnitHash {
			delete(st.Networks, name)
			continue
		}
		if manual || e.cfg.DegradedRetryInterval > 0 && (err != nil || time.Since(at) >= e.cfg.DegradedRetryInterval) {
			continue
		}
		next := "when it changes in Git"
		if e.cfg.DegradedRetryInterval > 0 {
			next = "at " + at.Add(e.cfg.DegradedRetryInterval).Local().Format("2006-01-02 15:04") + " or " + next
		}
		cur := actual.Networks[name]
		cur.RecreateFailed = fmt.Sprintf("its recreate failed (%s). podcd tries again %s. podcd reconcile tries it now", strings.SplitN(rec.Error, "\n", 2)[0], next)
		actual.Networks[name] = cur
	}
}

// degradedRetryDue reports whether degradedRetryInterval has passed since the last attempt at the version.
func (e *Engine) degradedRetryDue(o *state.OutOfSync) bool {
	at, err := time.Parse(time.RFC3339, o.At)
	return e.cfg.DegradedRetryInterval > 0 && (err != nil || time.Since(at) >= e.cfg.DegradedRetryInterval)
}

// logDegraded WARNs the first time this agent finds an application degraded at a version, then DEBUGs; after a
// restart or a lowered retryLimit too.
func (e *Engine) logDegraded(app string, o state.OutOfSync) {
	msg := degradedMessage(app, o.SpecHash, o.Attempts)
	if e.degradedLogged[app] == o.SpecHash {
		e.log.Debug(msg)
		return
	}
	if e.degradedLogged == nil {
		e.degradedLogged = map[string]string{}
	}
	e.degradedLogged[app] = o.SpecHash
	e.log.Warn(msg)
}

// degradedMessage says why an application is skipped.
func degradedMessage(app, hash string, attempts int) string {
	return fmt.Sprintf("application %s is degraded: version %s failed %d times and the previous version runs. podcd waits for degradedRetryInterval, a new commit, or `podcd reconcile`", app, model.ShortRev(hash), attempts)
}

// clearOutOfSync drops records whose application Git no longer wants at that version, or whose version is on disk
// (an apply that succeeded without its record saved). A protected application (its own resolution failed) keeps its
// record: Git may still want that version.
func clearOutOfSync(st *state.State, desired model.DesiredState, actual model.ActualState, protected map[string]bool, rend *renderer.Renderer) {
	want, unitHash := map[string]string{}, map[string]string{}
	for _, a := range desired.Applications {
		want[a.Name] = a.SpecHash()
		if u, err := rend.Render(a); err == nil {
			unitHash[a.Name] = model.HashBytes(u.Content)
		}
	}
	for name, rec := range st.Applications {
		o, cur := rec.OutOfSync, actual.Apps[name]
		if o == nil {
			continue
		}
		// The rendered unit, not the spec hash: a rollback of a hand-edited manifest leaves the same spec hash on disk.
		h, rendered := unitHash[name]
		onDisk := want[name] == o.SpecHash && rendered && cur.UnitFileHash == h
		if !protected[name] && want[name] != o.SpecHash || onDisk {
			rec.OutOfSync = nil
			st.Applications[name] = rec
		}
	}
}

// applyNetwork executes one network action; networks have no state.json record.
func (e *Engine) applyNetwork(ctx context.Context, action model.Action) error {
	switch action.Type {
	case model.ActionDelete:
		e.log.Warn("removing network", "network", action.App, "reason", action.Reason)
		if err := e.rt.RemoveNetwork(ctx, action.App); err != nil {
			return fmt.Errorf("removing network %s: %w", action.App, err)
		}
	case model.ActionRestart: // Git's version already, down or gone: there is no recreate to hold
		e.log.Info("starting network", "network", action.App, "reason", action.Reason)
		if err := e.rt.StartNetwork(ctx, *action.Network); err != nil {
			return fmt.Errorf("starting network %s: %w", action.App, err)
		}
	case model.ActionCreate, model.ActionUpdate:
		e.log.Info(string(action.Type)+" network", "network", action.App, "reason", action.Reason)
		for _, d := range action.Details {
			e.log.Debug("change", "network", action.App, "detail", d)
		}
		if err := e.rt.ApplyNetwork(ctx, *action.Network); err != nil {
			return fmt.Errorf("applying network %s: %w", action.App, err)
		}
	}
	return nil
}

func networkUnitHash(rend *renderer.Renderer, net *model.Network) string {
	u, _ := rend.RenderNetwork(*net)
	return model.HashBytes(u.Content)
}

// checkHealth probes every desired application, waiting only on the ones that just changed.
func (e *Engine) checkHealth(ctx context.Context, desired model.DesiredState, actual model.ActualState, applied []model.Action, st *state.State) ([]model.Health, error) {
	changed := map[string]bool{}
	for _, a := range applied {
		if a.Kind == model.KindApplication {
			changed[a.App] = true
		}
	}
	waiter, canWait := e.rt.(healthWaiter)

	var results []model.Health
	var bad []string
	for _, app := range desired.Applications {
		app = onDisk(app, *st, actual)
		var h model.Health
		if changed[app.Name] && canWait {
			h = waiter.WaitHealthy(ctx, app)
		} else {
			var err error
			h, err = e.rt.Health(ctx, app)
			if err != nil {
				h = model.Health{App: app.Name, Status: model.HealthUnknown, Message: err.Error(), CheckedAt: time.Now().UTC()}
			}
		}
		st.RecordHealth(h)
		results = append(results, h)
		if !h.OK() {
			bad = append(bad, fmt.Sprintf("%s (%s: %s)", app.Name, h.Status, h.Message))
			e.log.Error("application is not healthy", "app", app.Name, "status", string(h.Status), "detail", h.Message)
		} else {
			e.log.Debug("application is healthy", "app", app.Name, "detail", h.Message)
		}
	}
	if len(bad) > 0 {
		slices.Sort(bad)
		return results, fmt.Errorf("unhealthy after reconcile: %s", strings.Join(bad, ", "))
	}
	return results, nil
}

// onDisk is the application health judges: while Git's version is out of sync, the one on disk runs, with its own
// init containers.
func onDisk(app model.Application, st state.State, actual model.ActualState) model.Application {
	if st.Applications[app.Name].OutOfSync != nil {
		app.InitContainers = planner.OnDiskInitContainers(actual.Apps[app.Name].ManifestContent)
	}
	return app
}

// Index fetches the repository and returns its documents, unresolved.
func (e *Engine) Index(ctx context.Context, only ...string) (*config.Index, config.Values, map[string]string, []string, error) {
	return e.source.LoadIndex(ctx, only...)
}

// Health probes the desired applications without changing anything. As in Reconcile, applications that failed
// on their own are left out: the others are returned with the error.
func (e *Engine) Health(ctx context.Context) ([]model.Health, error) {
	desired, _, _, protected, resolveErr := e.desiredState(ctx)
	if resolveErr != nil && len(protected) == 0 {
		return nil, resolveErr
	}
	st, err := e.store.Load()
	if err != nil {
		e.log.Warn("could not read local state", "error", err)
	}
	var actual model.ActualState
	if slices.ContainsFunc(desired.Applications, func(a model.Application) bool { return st.Applications[a.Name].OutOfSync != nil }) {
		if actual, err = e.rt.Inspect(ctx); err != nil {
			return nil, err
		}
	}
	var out []model.Health
	for _, app := range desired.Applications {
		h, err := e.rt.Health(ctx, onDisk(app, st, actual))
		if err != nil {
			h = model.Health{App: app.Name, Status: model.HealthUnknown, Message: err.Error(), CheckedAt: time.Now().UTC()}
		}
		out = append(out, h)
	}
	return out, resolveErr
}

// Status is what `podcd status` reports: local, fast, and it works offline.
type Status struct {
	Identity  identity.Identity     `json:"identity"`
	Config    string                `json:"configPath"`
	Runtime   string                `json:"runtime"`
	Available bool                  `json:"runtimeAvailable"`
	Why       string                `json:"runtimeUnavailableReason,omitempty"`
	State     state.State           `json:"state"`
	Actual    model.ActualState     `json:"actual"`
	Repo      config.RepositorySpec `json:"repository"`
	// RetryLimit and Degraded read state.applications.*.outOfSync: degraded once attempts exceed the limit.
	RetryLimit int      `json:"retryLimit"`
	Degraded   []string `json:"degradedApplications,omitempty"`
}

// Degraded reports whether an application's retries for its out-of-sync version are used up.
func Degraded(rec state.AppRecord, retryLimit int) bool {
	return rec.OutOfSync != nil && rec.OutOfSync.Attempts > retryLimit
}

// Status reports what the agent knows without contacting Git.
func (e *Engine) Status(ctx context.Context) (Status, error) {
	st, err := e.store.Load()
	if err != nil {
		e.log.Warn("could not read local state", "error", err)
	}
	available, why := e.rt.Available(ctx)
	s := Status{
		Identity:   e.ident,
		Config:     e.cfg.Path,
		Runtime:    e.rt.Name(),
		Available:  available,
		Why:        why,
		State:      st,
		Repo:       redactedRepo(e.cfg.Repository),
		RetryLimit: e.cfg.RetryLimit,
	}
	for _, name := range slices.Sorted(maps.Keys(st.Applications)) {
		if Degraded(st.Applications[name], e.cfg.RetryLimit) {
			s.Degraded = append(s.Degraded, name)
		}
	}
	actual, err := e.rt.Inspect(ctx)
	if err != nil {
		return s, err
	}
	s.Actual = actual
	var conflicts []error
	for _, name := range actual.Names() {
		if c := actual.Apps[name].Conflict; c != "" {
			conflicts = append(conflicts, fmt.Errorf("application %q has %s", name, c))
		}
	}
	for _, name := range actual.NetworkNames() {
		if c := actual.Networks[name].Conflict; c != "" {
			conflicts = append(conflicts, fmt.Errorf("network %q has %s", name, c))
		}
	}
	if len(conflicts) > 0 {
		return s, &ConflictError{errors.Join(conflicts...)}
	}
	return s, nil
}

// ConflictError: unit files on the host conflict. The Status returned with it is complete.
type ConflictError struct{ err error }

func (e *ConflictError) Error() string { return e.err.Error() }

// Logs returns recent output for one application.
func (e *Engine) Logs(ctx context.Context, app string, lines int) (string, error) {
	return e.rt.Logs(ctx, app, lines)
}

func (e *Engine) prune(override *bool) bool {
	if override != nil {
		return *override
	}
	return e.cfg.PruneEnabled()
}

func (e *Engine) recordSuccess(st *state.State, started time.Time, offline []string, revs map[string]string, applied []model.Action, elapsed time.Duration) {
	att := &state.Attempt{
		At:        started.UTC(),
		Revisions: revs,
		Offline:   offline,
		Actions:   describeActions(applied),
		Duration:  elapsed.Round(time.Millisecond).String(),
	}
	st.LastAttempt = att
	st.LastSuccess = att
	st.FailureCount = 0
	e.save(st)
}

func (e *Engine) recordFailure(st *state.State, started time.Time, offline []string, revs map[string]string, cause error) {
	att := &state.Attempt{
		At:        started.UTC(),
		Revisions: revs,
		Offline:   offline,
		Error:     cause.Error(),
		Duration:  time.Since(started).Round(time.Millisecond).String(),
	}
	st.LastAttempt = att
	st.LastFailure = att
	st.FailureCount++
	e.save(st)
}

func (e *Engine) save(st *state.State) {
	if err := e.store.Save(*st); err != nil {
		e.log.Error("could not write local state", "error", err, "path", e.store.Path())
	}
}

func describeActions(actions []model.Action) []string {
	out := make([]string, 0, len(actions))
	for _, a := range actions {
		out = append(out, string(a.Type)+" "+a.Subject())
	}
	return out
}

// gitSecrets is the resolver for references in Git: it refuses the references agent.yaml uses for
// the agent's own access (repository token, registry logins), envFile and the SSH key.
func gitSecrets(cfg config.AgentConfig, tokenRefs map[string]string) *secrets.Resolver {
	var private, files []string
	for _, ref := range tokenRefs {
		private = append(private, ref)
	}
	for _, reg := range cfg.Registries {
		private = append(private, reg.Username, reg.Password)
	}
	if a := cfg.Repository.Auth; a != nil && a.SSHKeyPath != "" {
		files = append(files, a.SSHKeyPath)
	}
	if a := cfg.Repository.Auth; a != nil && a.SSHKey != "" {
		private = append(private, a.SSHKey)
	}
	// The agent's own AppRole: Git logging in with it would read the repository token.
	if v := cfg.Vault; v != nil {
		private = append(private, v.AppRole.RoleID, v.AppRole.SecretID)
	}
	return secrets.ForGit(cfg.SecretsDir, cfg.EnvFile, private, files...)
}

// redactedRepo is the repository as status shows it: a token in its URL hidden.
func redactedRepo(r config.RepositorySpec) config.RepositorySpec {
	r.URL = subprocess.RedactURLs(r.URL)
	return r
}
