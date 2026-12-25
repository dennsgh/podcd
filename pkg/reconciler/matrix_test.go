package reconciler

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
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

// The state matrix runs every combination of host state x Git change x apply outcome through several reconcile
// passes on a fake host (matrix_host_test.go) and checks the invariants below after each pass and at the end.
// Three apps share a repository: api carries the dimensions, cache shares api's network, web is a healthy app
// on its own network with a Git update that should apply.

// mxKnown are the failures on this commit: the cells each one covers and the violations it explains. A cell is
// skipped only when every violation it has is known; a line that no longer explains any cell fails the matrix.
// A fix deletes its line.
var mxKnown = []mxKnownBug{}

type mxKnownBug struct {
	why   string
	cells func(c mxCell) bool
	viol  string // a regexp
}

type mxCell struct {
	rt, op, net, host, git, out string
	limit                       int
}

func (c mxCell) String() string {
	return fmt.Sprintf("%s/%s/net=%s/host=%s/git=%s/out=%s/limit=%d", c.rt, c.op, c.net, c.host, c.git, c.out, c.limit)
}

var (
	mxRuntimes = []string{"podman", "docker"}
	mxOps      = []string{"reconcile", "prune", "remove-all"}
	mxNets     = []string{"none", "add", "delete", "rename-same", "rename-new", "subnet", "internal", "move", "both"}
	mxHosts    = []string{"absent", "running", "stopped", "crash-loop", "crash-loop-deactivating", "unit-gone", "manifest-empty",
		"interrupted", "interrupted-late", "out-of-sync", "degraded", "degraded-due", "conflict", "foreign", "foreign-net",
		"interrupted-conflict", "interrupted-broken", "marker-corrupt", "marker-bad", "foreign-on-net", "foreign-labelled", "extraneous", "dropped-back", "invisible-on-net", "attached-late", "marker-stale", "marker-v1", "marker-v1-old", "no-restart"}
	mxGits     = []string{"none", "update", "create", "delete-prune", "delete-keep"}
	mxOutcomes = []string{"ok", "fail-pre", "rolled-back", "restore-failed", "cancelled", "exits"}
)

const mxRetry = time.Hour // DefaultAgentConfig's degradedRetryInterval

// mxDocs is the repository: before (front .1, back .2; api and cache on front, web on back), or after a change.
func mxDocs(net, git string, before bool) string {
	type pod struct{ name, image, nets string }
	subnets := map[string]string{"front": "10.89.1.0/24", "back": "10.89.2.0/24"}
	front := "front"
	if net == "both" { // api on two networks, each recreated
		subnets["extra"] = "10.89.3.0/24"
	}
	api, apiImage := true, "aaaa"
	webImage := "1111"
	if !before {
		webImage = "2222"
		switch net {
		case "add":
			subnets["extra"] = "10.89.3.0/24"
		case "delete":
			delete(subnets, "front")
			front = ""
		case "rename-same", "rename-new":
			delete(subnets, "front")
			front, subnets["front2"] = "front2", "10.89.1.0/24"
			if net == "rename-new" {
				subnets["front2"] = "10.89.4.0/24"
			}
		case "subnet":
			subnets["front"] = "10.89.5.0/24"
		case "both":
			subnets["front"], subnets["extra"] = "10.89.5.0/24", "10.89.6.0/24"
		case "internal": // a recreate the subnet does not show
			subnets["front"] += ", internal: true"
		case "move":
			delete(subnets, "front")
			front = "back"
		}
		switch git {
		case "update":
			apiImage = "cccc"
		case "delete-prune", "delete-keep":
			api = false
		}
	}
	apiNets := front
	if !before && net == "add" || net == "both" {
		apiNets = "front,extra"
	}
	cacheNet := front // cache shares api's network where it stays, so a recreate takes it down too
	if !slices.Contains([]string{"none", "add", "subnet", "internal", "both"}, net) {
		cacheNet = "back"
	}
	pods := []pod{{"cache", "dddd", cacheNet}, {"web", webImage, "back"}}
	if api {
		pods = append([]pod{{"api", apiImage, apiNets}}, pods...)
	}
	var b strings.Builder
	for _, n := range slices.Sorted(maps.Keys(subnets)) {
		fmt.Fprintf(&b, "apiVersion: gitops.podcd.io/v1\nkind: Network\nmetadata: {name: %s}\nspec: {subnet: %s}\n---\n", n, subnets[n])
	}
	var names []string
	for _, p := range pods {
		names = append(names, p.name)
		ann := ""
		if p.nets != "" {
			ann = fmt.Sprintf("\n  annotations: {io.podcd.networks: %q}", p.nets)
		}
		fmt.Fprintf(&b, "apiVersion: v1\nkind: Pod\nmetadata:\n  name: %s%s\nspec:\n  containers:\n    - name: %s\n      image: example.com/%s@sha256:%s\n---\n",
			p.name, ann, p.name, p.name, p.image)
	}
	fmt.Fprintf(&b, "apiVersion: gitops.podcd.io/v1\nkind: Host\nmetadata: {name: vm-1}\nspec:\n  applications: [%s]\n", strings.Join(names, ", "))
	return b.String()
}

// mxFixture is one Git remote with a branch per (network change, Git change), and what each resolves to.
type mxFixture struct {
	remote string
	before map[string]model.DesiredState // by network change
	after  map[string]model.DesiredState // by branch
}

func mxBranch(net, git string) string {
	if git == "create" { // Git's side of a create is the same as none's
		git = "none"
	}
	return "s-" + net + "-" + git
}

func newMxFixture(t *testing.T) *mxFixture {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	fx := &mxFixture{remote: t.TempDir(), before: map[string]model.DesiredState{}, after: map[string]model.DesiredState{}}
	runGit(t, fx.remote, "init", "--quiet", "--initial-branch=main")
	runGit(t, fx.remote, "config", "user.email", "t@e.x")
	runGit(t, fx.remote, "config", "user.name", "t")
	branches := map[string]string{}
	for _, net := range mxNets {
		branches["before-"+net] = mxDocs(net, "", true)
		for _, git := range mxGits {
			branches[mxBranch(net, git)] = mxDocs(net, git, false)
		}
	}
	for _, br := range slices.Sorted(maps.Keys(branches)) {
		if err := os.WriteFile(filepath.Join(fx.remote, "config.yaml"), []byte(branches[br]), 0o600); err != nil {
			t.Fatal(err)
		}
		runGit(t, fx.remote, "add", "--all")
		runGit(t, fx.remote, "commit", "--quiet", "--allow-empty", "-m", br)
		runGit(t, fx.remote, "branch", "-f", br)
	}
	for _, br := range slices.Sorted(maps.Keys(branches)) {
		e := newMxEngine(t, fx, newMxHost(false), br)
		res, err := e.Plan(context.Background())
		if err != nil {
			t.Fatalf("resolving %s: %v", br, err)
		}
		if net, ok := strings.CutPrefix(br, "before-"); ok {
			fx.before[net] = res.Desired
		} else {
			fx.after[br] = res.Desired
		}
	}
	return fx
}

func newMxEngine(t *testing.T, fx *mxFixture, h *mxHost, branch string) *Engine {
	cfg := config.DefaultAgentConfig()
	cfg.Host = "vm-1"
	cfg.StateDir = t.TempDir()
	cfg.Repository = config.RepositorySpec{Name: "infra", URL: fx.remote, Revision: branch}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	e := &Engine{cfg: cfg, rt: h, rend: h.rend, store: &mxStore{}, log: log}
	e.ident.Host = "vm-1"
	repos, tokenRefs, valuesFiles := ReposFromConfig(cfg)
	e.source = &Source{Repos: repos, TokenRefs: tokenRefs, ValuesFiles: valuesFiles, Host: "vm-1", Secrets: secrets.Default("", ""), GitSecrets: secrets.ForGit("", "", nil), Log: log}
	return e
}

func mxFind(d model.DesiredState, name string) (model.Application, bool) {
	for _, a := range d.Applications {
		if a.Name == name {
			return a, true
		}
	}
	return model.Application{}, false
}

// updating: api is in Git before and after, at another version.
func (fx *mxFixture) updating(c mxCell) bool {
	v1, _ := mxFind(fx.before[c.net], "api")
	v2, ok := mxFind(fx.after[mxBranch(c.net, c.git)], "api")
	return ok && c.git != "create" && v1.SpecHash() != v2.SpecHash()
}

// mxRefused are the host states podcd must refuse rather than touch.
var mxRefused = []string{"conflict", "foreign", "foreign-net", "interrupted-conflict", "unit-gone", "marker-bad", "foreign-labelled", "marker-stale", "marker-v1"}

// mxRefusal is what the pass error says of api in a refused host state while Git names it.
var mxRefusal = map[string]string{"conflict": "two unit files", "interrupted-conflict": "two unit files", "foreign": "adoption conflict: unit",
	"foreign-net": `network "front": unit`, "unit-gone": "adoption conflict: ownership not verified", "marker-bad": "adoption conflict: ownership not verified",
	"foreign-labelled": "ownership conflict: unit", "marker-stale": "recovery conflict", "marker-v1": "recovery conflict"}

// possible prunes impossible and redundant cells.
func (fx *mxFixture) possible(c mxCell) bool {
	record := slices.Contains([]string{"out-of-sync", "degraded", "degraded-due"}, c.host)
	refused := slices.Contains(mxRefused, c.host)
	deleted := strings.HasPrefix(c.git, "delete")
	applies := !deleted && !refused && (fx.updating(c) || c.git == "create" ||
		slices.Contains([]string{"unit-gone", "manifest-empty", "interrupted", "interrupted-late", "interrupted-broken", "marker-corrupt", "marker-bad", "marker-v1-old"}, c.host))
	limitMatters := c.host == "degraded" || c.host == "degraded-due" || c.out == "rolled-back" && c.host == "running"
	switch {
	case (strings.HasPrefix(c.host, "interrupted") || strings.HasPrefix(c.host, "marker") || c.host == "crash-loop-deactivating") && c.rt == "docker": // docker has neither
	case c.host == "interrupted-late" && (!fx.updating(c) || !slices.Contains([]string{"ok", "rolled-back", "fail-pre"}, c.out)):
	case c.host == "crash-loop-deactivating" && (c.git != "none" || c.out != "ok"):
	case c.host == "foreign-net" && (c.net != "none" && c.net != "subnet" || c.git != "none"): // Git must declare front
	case c.out == "exits" && !slices.Contains([]string{"running", "stopped", "absent"}, c.host):
	case c.host == "absent" && c.git != "create", c.git == "create" && c.host != "absent" && !refused:
	case record && !fx.updating(c): // a record is for a version Git wants and the host does not run
	case c.host == "out-of-sync" && c.limit == 0: // no attempt is below a limit of 0
	case c.out != "ok" && !applies: // nothing applies Git's version of api: the outcome never shows
	case c.out == "cancelled" && c.limit != 0: // a cancel is no attempt: limit 0 shows one counted
	case c.out != "cancelled" && !limitMatters && c.limit != 1:
	case c.out == "restore-failed" && !slices.Contains([]string{"running", "stopped", "unit-gone", "manifest-empty", "degraded-due"}, c.host):
	case c.net == "add" && !slices.Contains([]string{"running", "unit-gone", "absent", "degraded"}, c.host):
	case c.git == "update" && !slices.Contains([]string{"none", "subnet", "internal", "both"}, c.net): // the network change already updates api
	case c.net == "internal" && (c.op != "reconcile" || !slices.Contains([]string{"running", "manifest-empty", "foreign-on-net", "invisible-on-net", "attached-late"}, c.host)): // as subnet, on fewer hosts
	case c.net == "both" && (c.op != "reconcile" || !slices.Contains([]string{"running", "manifest-empty", "foreign-on-net", "invisible-on-net", "attached-late", "no-restart"}, c.host)): // attached-late: extra is recreated, then front held
	case c.host == "attached-late" && (c.git == "create" || c.op == "reconcile" && (c.net == "none" || c.net == "add") || !slices.Contains([]string{"ok", "fail-pre", "rolled-back"}, c.out)): // a network of the host must change
	case c.out == "cancelled" && !slices.Contains([]string{"running", "degraded-due", "interrupted"}, c.host):
	case deleted && !slices.Contains([]string{"running", "crash-loop", "unit-gone", "interrupted", "conflict", "interrupted-broken", "marker-corrupt", "marker-bad", "foreign-on-net", "foreign-labelled", "extraneous", "attached-late", "marker-stale"}, c.host):
	case (c.host == "foreign" || c.host == "foreign-labelled") && c.net != "none" && c.net != "subnet": // api is refused, whatever else changes
	case c.host == "foreign-on-net" && c.git == "create":
	case c.host == "extraneous" && (c.op != "reconcile" || c.net != "none" && c.net != "subnet" || c.git == "create" || c.git == "update"):
	case c.host == "dropped-back" && (c.op != "reconcile" || c.git != "none" && c.git != "update"):
	case c.host == "marker-stale" && (c.op != "reconcile" || c.net != "none" && c.net != "subnet" || c.git == "create"):
	case c.host == "marker-v1" && (c.op != "reconcile" || !fx.updating(c) || c.net != "none"):
	case c.host == "marker-v1-old" && (c.op != "reconcile" || c.net != "none" || c.git != "none" && c.git != "update" || c.out != "ok"):
	case c.host == "invisible-on-net" && (c.op != "reconcile" || !slices.Contains([]string{"none", "subnet", "internal", "both"}, c.net) || c.git != "none" && c.git != "update"):
	case c.host == "no-restart" && (c.op != "reconcile" || c.net != "subnet" && c.net != "both" || c.git != "none" && c.git != "update" || c.out != "ok"): // a recreate must restart it
	case c.host == "conflict" && c.git != "none" && c.git != "delete-prune", c.host == "interrupted-conflict" && c.git != "none":
	case c.op == "remove-all" && (c.net != "none" || c.git != "none" || c.out != "ok" ||
		!slices.Contains([]string{"running", "unit-gone", "conflict", "foreign-on-net", "foreign-labelled", "attached-late"}, c.host)):
	case c.op == "prune" && (c.out != "ok" || c.git != "none" && (c.git != "delete-prune" || !slices.Contains([]string{"conflict", "foreign-on-net"}, c.host)) || !slices.Contains([]string{"delete", "rename-new", "move", "subnet"}, c.net) ||
		!slices.Contains([]string{"running", "unit-gone", "degraded", "conflict", "foreign-on-net"}, c.host)):
	default:
		return true
	}
	return false
}

// seed puts the host and state.json in the cell's state before the first pass.
func (fx *mxFixture) seed(t *testing.T, c mxCell, h *mxHost, store *mxStore) {
	t.Helper()
	install := func(app model.Application, running bool) *mxApp {
		u, err := h.rend.Render(app)
		if err != nil {
			t.Fatal(err)
		}
		a := &mxApp{unit: u.Content, manifest: u.Manifest}
		h.apps[app.Name] = a
		if running {
			if err := h.start(app.Name, a.unit, a.manifest); err != nil {
				t.Fatal(err)
			}
		}
		return a
	}
	before := fx.before[c.net]
	for _, n := range before.Networks {
		u, err := h.rend.RenderNetwork(n)
		if err != nil {
			t.Fatal(err)
		}
		h.nets[n.Name] = &mxNet{unit: u.Content, subnet: n.Subnet}
		if err := h.createNet(n.Name); err != nil {
			t.Fatal(err)
		}
	}
	st, _ := store.Load()
	for _, app := range before.Applications {
		if app.Name == "api" {
			continue
		}
		install(app, true)
		st.RecordApplied(app, "before", time.Now())
	}
	v1, _ := mxFind(before, "api")
	target, wanted := mxFind(fx.after[mxBranch(c.net, c.git)], "api")
	if wanted {
		h.outcome[target.SpecHash()] = c.out
		h.crashes[target.SpecHash()] = c.out == "exits" // starts, then exits within seconds
	}
	if c.host != "absent" && c.git != "create" && c.host != "dropped-back" { // dropped-back: Git dropped it, prune off, now back
		st.RecordApplied(v1, "before", time.Now())
	}
	switch c.host {
	case "absent":
	case "running", "out-of-sync", "degraded", "degraded-due", "dropped-back":
		install(v1, true)
	case "invisible-on-net": // and a container on front podcd cannot see: no unit, no label
		install(v1, true)
		h.attach("front")
	case "attached-late": // the same container, attached once the pass has inspected the host
		install(v1, true)
		h.onNet = func(name string) {
			if name == "front" {
				h.attach(name)
			}
		}
	case "extraneous": // and old, podcd's, on front, which Git never declares
		install(v1, true)
		old := v1
		old.Name = "old"
		install(old, true)
	case "no-restart": // runs, and does not start again once stopped
		install(v1, true)
		h.broken[v1.SpecHash()] = true
	case "stopped":
		install(v1, false)
	case "crash-loop", "crash-loop-deactivating":
		h.crashes[v1.SpecHash()] = true // deactivating: caught between two attempts, a state the fake's Inspect maps as podman.go does
		install(v1, true)
	case "unit-gone":
		a := install(v1, true)
		a.unit, a.ctr.orphan = nil, true
	case "manifest-empty":
		install(v1, true).manifest = []byte{}
	case "interrupted", "interrupted-conflict", "interrupted-broken", "marker-v1-old": // cut short after the stop, before the new files
		a := install(v1, false)
		a.marker = &mxMarker{unit: a.unit, manifest: a.manifest, newUnit: []byte("the unit the update writes"), wasRunning: true}
		h.broken[v1.SpecHash()] = c.host == "interrupted-broken" // the previous version does not start again
		// marker-v1-old: written by an earlier podcd, without the hash of the unit it writes.
		if c.host == "marker-v1-old" {
			a.marker.newUnit = nil
		}
	case "marker-stale": // the unit on disk is neither the one the update replaced nor the one it wrote
		a := install(v1, false)
		a.marker = &mxMarker{unit: []byte("[Kube]\nYaml=/kube/api.yaml\n"), manifest: a.manifest, newUnit: []byte("the unit the update writes"), wasRunning: true}
	case "marker-corrupt": // cut short after the stop; the marker cannot be read
		install(v1, false).marker = &mxMarker{corrupt: true}
	case "marker-bad": // a marker moved aside by an earlier pass, nothing else left
		h.apps["api"] = &mxApp{bad: true}
	case "interrupted-late", "marker-v1": // cut short after Git's files were written; marker-v1: by an earlier podcd
		a := install(v1, false)
		u, err := h.rend.Render(target)
		if err != nil {
			t.Fatal(err)
		}
		a.marker = &mxMarker{unit: a.unit, manifest: a.manifest, newUnit: u.Content, wasRunning: true}
		if c.host == "marker-v1" {
			a.marker.newUnit = nil
		}
		a.unit, a.manifest = u.Content, u.Manifest
	case "foreign-net": // a hand-made unit for front, which Git declares
		install(v1, true)
		h.nets["front"].foreign, h.nets["front"].unit = true, []byte("[Network]\nNetworkName=front\n")
	case "conflict":
		install(v1, true)
	case "foreign-on-net": // and a hand-made unit Git does not declare, on front
		install(v1, true)
		legacy := &mxApp{foreign: true, unit: []byte("[Kube]\nYaml=/srv/legacy.yaml\nNetwork=" + renderer.NetworkFileName("front") + "\n"), manifest: []byte("kind: Pod\n")}
		h.apps["legacy"] = legacy
		if err := h.start("legacy", legacy.unit, legacy.manifest); err != nil {
			t.Fatal(err)
		}
	case "foreign": // a hand-made unit of that name, on none of podcd's networks
		a := install(v1, true)
		a.unit, a.ctr.nets, a.foreign = []byte("[Kube]\nYaml=/srv/api.yaml\n"), nil, true
	case "foreign-labelled": // a hand-made unit of that name on front, whose containers carry podcd's labels
		a := install(v1, true)
		a.unit, a.foreign, a.labelled = []byte("[Kube]\nYaml=/srv/api.yaml\nNetwork="+renderer.NetworkFileName("front")+"\n"), true, true
	}
	if strings.HasSuffix(c.host, "conflict") { // systemd runs the second file; the first, kept by Inspect, joins no network
		a := h.apps["api"]
		a.unit2 = a.unit
		a.unit = regexp.MustCompile(`(?m)^Network=.*\n`).ReplaceAll(a.unit, nil)
	}
	attempts := map[string]int{"out-of-sync": c.limit, "degraded": c.limit + 1, "degraded-due": c.limit + 1}[c.host]
	for range attempts {
		st.RecordRolledBack(target, "old", fmt.Errorf("starting podcd-api.service: injected: %w", runtime.ErrRolledBack), time.Now())
	}
	if c.host == "degraded-due" {
		rec := st.Applications["api"]
		rec.OutOfSync.At = time.Now().Add(-2 * mxRetry).UTC().Format(time.RFC3339)
		st.Applications["api"] = rec
	}
	if err := store.Save(st); err != nil {
		t.Fatal(err)
	}
}

// mxRun is one cell's run: the passes so far and the violations found.
type mxRun struct {
	c          mxCell
	e          *Engine
	h          *mxHost
	store      *mxStore
	desired    model.DesiredState
	clock      time.Duration
	log        []string
	violations []string
	design     []string
	retriedAt  map[string]time.Duration // a degraded version's last try, by spec
	lastErr    string
	lastPlan   model.Plan // what the last pass set out to do
	lastApply  []model.Action
	settled    bool
	recovered  bool // api, no longer in Git, had its interrupted update put back: it is no longer podcd's to touch
}

func (r *mxRun) violate(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	if !slices.Contains(r.violations, msg) {
		r.violations = append(r.violations, msg)
	}
}

// target is Git's version of an app, or false when Git does not declare it.
func (r *mxRun) target(name string) (model.Application, bool) { return mxFind(r.desired, name) }

// runsGit reports whether the host runs Git's version of the app, files included.
func (r *mxRun) runsGit(name string) bool {
	app, ok := r.target(name)
	a := r.h.apps[name]
	if !ok || a == nil || a.ctr == nil || a.ctr.state != "running" {
		return false
	}
	u, _ := r.h.rend.Render(app)
	return a.ctr.spec == app.SpecHash() && string(a.unit) == string(u.Content) && string(a.manifest) == string(u.Manifest)
}

// crashesAtGit reports whether the app runs Git's version and that version crash-loops.
func (r *mxRun) crashesAtGit(name string) bool {
	app, ok := r.target(name)
	a := r.h.apps[name]
	return ok && a != nil && a.ctr != nil && a.ctr.spec == app.SpecHash() && a.ctr.state == "restarting"
}

func (r *mxRun) records() map[string]state.OutOfSync {
	st, _ := r.store.Load()
	out := map[string]state.OutOfSync{}
	for name, rec := range st.Applications {
		if rec.OutOfSync != nil {
			out[name] = *rec.OutOfSync
		}
	}
	return out
}

func (r *mxRun) snapshot() string {
	recs := r.records()
	var b strings.Builder
	for _, name := range slices.Sorted(maps.Keys(recs)) {
		fmt.Fprintf(&b, "record %s %s x%d; ", name, model.ShortRev(recs[name].SpecHash), recs[name].Attempts)
	}
	return r.h.snapshot() + b.String() + "err=" + r.lastErr
}

// pass runs one reconcile (or podcd prune, or podcd remove --all) and checks the per-pass invariants.
func (r *mxRun) pass(op string) {
	before := r.records()
	ranBefore := map[string]string{}
	for name, a := range r.h.apps {
		if a.ctr != nil && a.ctr.state != "exited" {
			ranBefore[name] = a.ctr.spec
		}
	}
	marked := r.h.apps["api"] != nil && r.h.apps["api"].marker != nil
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r.h.cancel, r.h.calls, r.h.applies, r.h.probed, r.h.netStops, r.h.heldNets = cancel, nil, nil, nil, nil, nil
	var err error
	if op != "reconcile" {
		var res RemoveResult
		if op == "prune" {
			res, err = r.e.Prune(ctx)
		} else {
			res, err = r.e.Remove(ctx, nil, true)
		}
		if err == nil && len(res.Failed) > 0 {
			err = fmt.Errorf("%s failed: %v", op, res.Failed)
		}
	} else {
		var res Result
		res, err = r.e.Reconcile(ctx, Options{})
		r.lastPlan, r.lastApply = res.Plan, res.Applied
		r.lastErr = ""
		if err != nil {
			r.lastErr = err.Error()
		}
	}
	errText := "<nil>"
	if err != nil {
		errText = strings.ReplaceAll(err.Error(), "\n", " | ")
	}
	r.log = append(r.log, fmt.Sprintf("pass %d %s (+%s): calls %v\n    error: %s\n    host: %s", len(r.log), op, r.clock, r.h.calls, errText, r.h.snapshot()))
	r.checkHost()
	r.checkHeld(errText)
	if op == "reconcile" {
		r.checkHoldsReported(errText)
	}
	r.checkDropped(marked)
	r.checkExtraneous()
	r.checkRollbacks()
	r.checkRestarted(ranBefore)
	if op == "reconcile" {
		r.checkRecords(before, err)
		r.checkRetries(before)
	}
}

// inv2: never touch a foreign or conflicting unit. inv4: no network goes while a running version uses it.
func (r *mxRun) checkHost() {
	for _, v := range r.h.violations {
		r.violate("%s", v)
	}
	r.h.violations = nil
	for _, lost := range r.h.lostNetworks() {
		r.violate("inv4: %s runs with that network gone or recreated under it", lost)
	}
}

// inv10: a held network never causes a stop: neither its own operation nor one on another network, run while it is
// held, stops an app on it. One case is no stop under a hold: the recreate of another network of the app stopped it
// before podcd found this one held, by trying it later in the pass. A network the plan holds has no such stop. Bringing
// the app back is recovery from that recreate, and inv4 requires it. A network operation that fails has stopped nothing:
// what it took down, it brings back.
func (r *mxRun) checkHeld(errText string) {
	for _, st := range r.h.netStops {
		for _, n := range st.nets {
			// Tried only after the stop: held since then. One held from the start, or for another hold, is never tried.
			tried := slices.IndexFunc(r.h.calls, func(c string) bool { return c == "apply network "+n || c == "remove network "+n })
			before := tried > slices.Index(r.h.calls, st.op) && !slices.ContainsFunc(r.lastPlan.Actions, func(a model.Action) bool {
				return a.Kind == model.KindNetwork && a.App == n && strings.HasPrefix(a.Reason, "held: ")
			})
			if strings.Contains(errText, `network "`+n+`" is held: `) && !before {
				r.violate("inv10: network %s is held, but %s stopped %s on it", n, st.op, st.app)
			}
		}
		if _, network, _ := strings.Cut(st.op, " network "); strings.Contains(errText, `network "`+network+`" stays pending`) {
			r.violate("inv10: %s stopped %s, then failed", st.op, st.app)
		}
	}
}

// inv10: the pass error reports every hold the runtime made, and an application it says waits for one is not applied.
func (r *mxRun) checkHoldsReported(errText string) {
	for _, n := range r.h.heldNets {
		if !strings.Contains(errText, `network "`+n+`" is held: `) {
			r.violate("inv10: the runtime held network %s, and the pass error does not say so", n)
		}
	}
	for _, m := range regexp.MustCompile(`application "(\w+)": network "\w+" is held: `).FindAllStringSubmatch(errText, -1) {
		if slices.ContainsFunc(r.h.calls, func(c string) bool { return strings.HasPrefix(c, "apply "+m[1]+" ") }) {
			r.violate("inv10: %s waits for a held network, and is applied all the same", m[1])
		}
	}
}

// inv7: an app Git dropped (prune: false) is podcd's only for the recovery of its interrupted update, done once:
// otherwise podcd neither restarts, updates nor probes it.
func (r *mxRun) checkDropped(marked bool) {
	if _, wanted := r.target("api"); wanted {
		return
	}
	if r.recovered || r.c.git == "delete-keep" && !marked {
		for _, call := range append(slices.Clone(r.h.calls), r.h.probed...) {
			if call == "api" || strings.HasSuffix(call, " api") || strings.Contains(call, " api ") {
				r.violate("inv7: api, no longer in Git, is touched after its interrupted update was put back, or without one: %s", call)
			}
		}
	}
	if a := r.h.apps["api"]; marked && a != nil && a.marker == nil {
		r.recovered = true
	}
}

// inv9: an app of podcd's Git does not name (extraneous) is never touched while pruning is off.
func (r *mxRun) checkExtraneous() {
	if r.c.git != "delete-keep" {
		return
	}
	for _, call := range r.h.calls {
		if strings.HasSuffix(call, " old") || strings.Contains(call, " old ") {
			r.violate("inv9: old, extraneous, is touched while pruning is off: %s", call)
		}
	}
}

// inv3: a version that ran before a failed update runs again afterwards, or the error says its restore failed.
func (r *mxRun) checkRollbacks() {
	for _, ap := range r.h.applies {
		if ap.err == nil || ap.ranBefore == "" {
			continue
		}
		a := r.h.apps[ap.app]
		if a != nil && a.ctr != nil && a.ctr.state != "exited" {
			continue
		}
		if !strings.Contains(ap.err.Error(), "restoring the previous version") {
			r.violate("inv3: %s ran %s before its failed update and runs nothing after it; the error does not say so: %s",
				ap.app, model.ShortRev(ap.ranBefore), firstLine(ap.err.Error()))
		}
	}
}

// inv4: an app podcd took down in a pass (a network recreated or removed under it) runs again by its end.
func (r *mxRun) checkRestarted(ranBefore map[string]string) {
	for _, name := range slices.Sorted(maps.Keys(ranBefore)) {
		a := r.h.apps[name]
		if a == nil || a.ctr != nil && a.ctr.state != "exited" || slices.ContainsFunc(r.h.applies, func(ap mxApplyRec) bool {
			return ap.app == name && ap.err != nil && (ap.ranBefore != "" || strings.Contains(ap.err.Error(), "restoring the previous version"))
		}) || r.h.broken[ranBefore[name]] && strings.Contains(r.lastErr, "restarting "+name+": ") {
			continue // gone with Git, its own failed update, which inv3 judges, or a version that does not start again, which the error names
		}
		cause := "an action of this pass"
		for _, call := range r.h.calls {
			if strings.Contains(call, "network") {
				cause = call
				break
			}
		}
		r.violate("inv4: %s ran before the pass and is down after it (%s)", name, cause)
	}
}

// inv5: records and metrics agree: behind while out of sync, degraded = attempts > retryLimit, a record clears
// only once Git's version runs or Git no longer wants it.
func (r *mxRun) checkRecords(before map[string]state.OutOfSync, err error) {
	var b strings.Builder
	if werr := r.e.WriteMetrics(&b, "test"); werr != nil {
		r.violate("inv5: metrics: %v", werr)
		return
	}
	metrics := b.String()
	after := r.records()
	behind := strings.Contains(metrics, "podcd_repository_behind{repository=\"infra\"} 1")
	if len(after) > 0 && !behind {
		r.violate("inv5: an app is out of sync but podcd_repository_behind is 0")
	}
	for name, o := range after {
		want := fmt.Sprintf("podcd_application_degraded{application=%q} %d", name, bit(o.Attempts > r.c.limit))
		if !strings.Contains(metrics, want) {
			r.violate("inv5: %s has %d attempts at limit %d, metrics lack %q", name, o.Attempts, r.c.limit, want)
		}
	}
	for name, o := range before {
		if _, kept := after[name]; kept {
			continue
		}
		app, wanted := r.target(name)
		if wanted && app.SpecHash() == o.SpecHash && !r.runsGit(name) {
			r.violate("inv5: %s's record for %s cleared, but that version, still Git's, does not run", name, model.ShortRev(o.SpecHash))
		}
	}
	if err != nil {
		return
	}
	for _, app := range r.desired.Applications {
		if _, ok := after[app.Name]; !ok && !r.runsGit(app.Name) {
			r.violate("inv5: the pass succeeded, behind is %v, but %s does not run Git's version and has no record", behind, app.Name)
		}
	}
}

// inv1: a degraded version is tried at most once per degradedRetryInterval.
func (r *mxRun) checkRetries(before map[string]state.OutOfSync) {
	for _, ap := range r.h.applies {
		o, ok := before[ap.app]
		if !ok || o.SpecHash != ap.spec || o.Attempts <= r.c.limit || errors.Is(ap.err, context.Canceled) {
			continue
		}
		if last, ok := r.retriedAt[ap.spec]; ok && r.clock-last < mxRetry {
			r.violate("inv1: degraded %s is tried again %s after its last try, within degradedRetryInterval: %s",
				ap.app, r.clock-last, firstLine(fmt.Sprint(ap.err)))
		}
		r.retriedAt[ap.spec] = r.clock
	}
}

var mxHostRefusals = []string{"is already used", "Pool overlaps", "is being used", "active endpoints", "could not be found", "not found"}

// inv1 and inv6, after the last pass: each app converged, is degraded with a record, is refused as a conflict,
// or fails with a stable error that explains why; web converges unless the documented design blocks it.
func (r *mxRun) checkEnd() {
	if !r.settled {
		r.violate("inv1: the host never settled: each pass still changes something")
	}
	if r.settled && r.lastErr != "" && len(r.lastApply) > 0 {
		r.violate("inv1: no progress: every pass repeats %s and fails the same way", describeActions(r.lastApply))
	}
	for _, refusal := range mxHostRefusals {
		if strings.Contains(r.lastErr, refusal) {
			r.violate("inv1: stuck on podcd's own ordering: the host refuses it (%q) on every pass", refusal)
		}
	}
	if a := r.h.apps["api"]; a != nil && a.marker != nil && !strings.Contains(r.lastErr, "recovery pending: ") &&
		(!a.marker.corrupt || !strings.Contains(r.lastErr, "its update marker cannot be read. Once this is cleared, podcd moves the marker aside")) &&
		!strings.Contains(r.lastErr, "restoring the version that an interrupted update of api replaced") {
		r.violate("inv3: api's interrupted update never put its previous version back, and the error does not say why")
	}
	untouchable := slices.Contains(mxRefused, r.c.host) || r.c.host == "foreign-on-net" || r.c.git == "delete-keep" // api dropped, unpruned: foreign
	if strings.Contains(r.lastErr, "podcd waits until it leaves") && !untouchable {
		r.violate("inv1: a network waits for a refused or foreign app, but there is none: %s", firstLine(r.lastErr))
	}
	if strings.Contains(r.lastErr, "is attached and podcd does not manage it") && !untouchable && r.h.apps["stray"] == nil {
		r.violate("inv1: a network waits for a container that is not podcd's, but there is none: %s", firstLine(r.lastErr))
	}
	for _, n := range r.desired.Networks {
		if got := r.h.nets[n.Name]; (got == nil || !got.exists || got.subnet != n.Subnet || got.internal != n.Internal) && !strings.Contains(r.lastErr, fmt.Sprintf("network %q", n.Name)) {
			r.violate("inv1: network %s does not run Git's version, and the error does not say why: %s", n.Name, firstLine(r.lastErr))
		}
	}
	r.checkVisible()
	recs := r.records()
	for _, name := range []string{"api", "cache", "web"} {
		_, wanted := r.target(name)
		switch {
		case !wanted && r.c.git == "delete-prune" && r.h.apps[name] != nil:
			if !slices.Contains(mxRefused, r.c.host) {
				r.stuck(name, "is still on the host though Git dropped it")
			}
		case !wanted:
		case r.runsGit(name):
		case recs[name].Attempts > r.c.limit:
		case name == "api" && slices.Contains(mxRefused, r.c.host) && regexp.MustCompile(`two unit files|adoption conflict|ownership conflict|recovery conflict`).MatchString(r.lastErr):
		case regexp.MustCompile(`application "` + name + `": network "\w+" is held: `).MatchString(r.lastErr): // checkVisible: the plan says so too
		case name == "api" && r.crashesAtGit(name) && recs[name].Attempts == 0:
			r.design = append(r.design, "inv1: Git's version of api starts, then exits: applied, no rollback, no record; every pass fails unhealthy")
		case name == "api" && r.settled && strings.Contains(r.lastErr, "injected"):
		default:
			r.stuck(name, "does not run Git's version")
		}
	}
}

// inv8: an app podcd's ownership of is not established is never reported as converged: one Git names is refused
// with the conflict, one Git does not name and only labels or a set-aside marker name is reported by the plan.
func (r *mxRun) checkVisible() {
	if _, wanted := r.target("api"); wanted && !strings.Contains(r.lastErr, mxRefusal[r.c.host]) {
		r.violate("inv8: api is refused in host state %s, but the error does not say %q: %s", r.c.host, mxRefusal[r.c.host], firstLine(r.lastErr))
	}
	if a := r.h.apps["api"]; (r.c.host == "marker-stale" || r.c.host == "marker-v1") && (a == nil || a.marker == nil) {
		r.violate("inv8: a marker in recovery conflict is gone")
	}
	res, _ := r.e.Plan(context.Background())
	for _, m := range regexp.MustCompile(`(?m)^network "(\w+)" is held: `).FindAllStringSubmatch(r.lastErr, -1) {
		if !slices.ContainsFunc(res.Plan.Actions, func(x model.Action) bool {
			return x.Kind == model.KindNetwork && x.App == m[1] && strings.HasPrefix(x.Reason, "held: ")
		}) {
			r.violate("inv8: network %s is held, but the plan does not say so", m[1])
		}
	}
	if r.c.host == "extraneous" {
		old, keep := r.h.apps["old"], r.c.git == "delete-keep"
		switch {
		case !keep && old != nil:
			r.violate("inv9: old, extraneous, is still on the host with pruning on")
		case keep && (old == nil || old.ctr == nil || old.ctr.state != "running"):
			r.violate("inv9: old, extraneous, does not run as it did with pruning off")
		case keep && !slices.ContainsFunc(res.Plan.Actions, func(x model.Action) bool { return x.App == "old" && strings.Contains(x.Reason, "(extraneous)") }):
			r.violate("inv9: the plan does not report old as extraneous")
		}
	}
	for _, name := range slices.Sorted(maps.Keys(r.h.apps)) {
		a := r.h.apps[name]
		if !a.unowned() {
			continue
		}
		_, wanted := r.target(name)
		if unverified := a.unit == nil && a.unit2 == nil && !a.foreign; wanted || !unverified && !a.foreign {
			if !regexp.MustCompile(`application "` + name + `": (two unit files|adoption conflict|ownership conflict|recovery conflict)`).MatchString(r.lastErr) {
				r.violate("inv8: %s's ownership is not established, Git names it or its evidence conflicts, and the error does not say so: %s", name, firstLine(r.lastErr))
			}
			continue
		}
		if !a.foreign && !slices.ContainsFunc(res.Plan.Actions, func(x model.Action) bool { return x.App == name && strings.Contains(x.Reason, model.NotVerified) }) {
			r.violate("inv8: the plan does not report %s, named only by labels or a set-aside marker", name)
		}
	}
}

// stuck reports an app that did not converge: a design question when api's own, explained failure (or
// stops every pass before it, as the docs say the first failure does; else a violation (a refusal included).
// inv6: a failed recovery of an interrupted update stops only its own app.
func (r *mxRun) stuck(name, what string) {
	if name != "api" && r.settled && strings.Contains(r.lastErr, "applying api") && strings.Contains(r.lastErr, "injected") &&
		!strings.Contains(r.lastErr, "restoring the version that an interrupted update of api") {
		r.design = append(r.design, fmt.Sprintf("inv6: %s %s: api's failure stops every pass first: %s", name, what, firstLine(r.lastErr)))
		return
	}
	r.violate("inv1: %s %s after %d passes; last error: %s", name, what, len(r.log), firstLine(r.lastErr))
}

func firstLine(s string) string {
	line, _, _ := strings.Cut(s, "\n")
	return line
}

// mxSummary groups violations and design questions across cells, for the log of the whole matrix.
type mxSummary struct {
	mu     sync.Mutex
	cells  int
	passes int
	groups map[string][]string
	used   map[int]int // cells each mxKnown line explains
}

func (s *mxSummary) known(i int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.used[i]++
}

var mxDigits = regexp.MustCompile(`[0-9a-f]{12}|\d+[hms]\S*|\d+ attempts|limit \d|x\d`)

func (s *mxSummary) add(kind string, c mxCell, msgs []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range msgs {
		key := kind + " " + mxDigits.ReplaceAllString(m, "#")
		s.groups[key] = append(s.groups[key], c.String())
	}
}

func TestStateMatrix(t *testing.T) {
	fx := newMxFixture(t)
	sum := &mxSummary{groups: map[string][]string{}, used: map[int]int{}}
	t.Cleanup(func() {
		t.Logf("%d cells, %d passes", sum.cells, sum.passes)
		for _, k := range slices.Sorted(maps.Keys(sum.groups)) {
			cells := sum.groups[k]
			t.Logf("%4d  %s\n        e.g. %s", len(cells), k, cells[0])
		}
		if strings.Contains(flag.Lookup("test.run").Value.String(), "/") {
			return // a subset of the cells: a line may explain none of them
		}
		for i, k := range mxKnown {
			if sum.used[i] == 0 {
				t.Errorf("mxKnown line explains no cell any more, remove it: %s", k.why)
			} else {
				t.Logf("known (%d cells): %s", sum.used[i], k.why)
			}
		}
	})
	for _, rt := range mxRuntimes {
		for _, op := range mxOps {
			for _, net := range mxNets {
				for _, host := range mxHosts {
					for _, git := range mxGits {
						for _, out := range mxOutcomes {
							for _, limit := range []int{0, 1} {
								c := mxCell{rt, op, net, host, git, out, limit}
								if !fx.possible(c) {
									continue
								}
								sum.cells++
								t.Run(c.String(), func(t *testing.T) {
									t.Parallel()
									runMxCell(t, fx, c, sum)
								})
							}
						}
					}
				}
			}
		}
	}
}

func runMxCell(t *testing.T, fx *mxFixture, c mxCell, sum *mxSummary) {
	h := newMxHost(c.rt == "docker")
	branch := mxBranch(c.net, c.git)
	e := newMxEngine(t, fx, h, branch)
	e.cfg.RetryLimit = c.limit
	prune := c.git != "delete-keep"
	e.cfg.Prune = &prune
	r := &mxRun{c: c, e: e, h: h, store: e.store.(*mxStore), desired: fx.after[branch], retriedAt: map[string]time.Duration{}}
	fx.seed(t, c, h, r.store)
	r.log = append(r.log, "seed: "+h.snapshot())

	// Up to 5 passes, then degradedRetryInterval passes and up to 3 more. A phase ends at a fixed point.
	for phase, max := range []int{5, 3} {
		if phase > 0 {
			if len(r.records()) == 0 && r.settled {
				break // nothing waits on the clock
			}
			r.store.advance(mxRetry + time.Minute)
			r.clock += mxRetry + time.Minute
		}
		r.settled = false
		prev := ""
		for i := range max {
			r.pass("reconcile")
			if phase == 0 && i == 0 && c.op != "reconcile" {
				r.pass(c.op)
			}
			// The same host after a pass that stopped apps is a stop and restart every pass, not a fixed point.
			if s := r.snapshot(); s == prev && len(r.h.netStops) == 0 {
				r.settled = true
				break
			} else {
				prev = s
			}
		}
	}
	r.checkEnd()

	sum.mu.Lock()
	sum.passes += len(r.log) - 1
	sum.mu.Unlock()
	sum.add("DESIGN", c, r.design)
	var unknown, whys []string
	for _, v := range r.violations {
		i := slices.IndexFunc(mxKnown, func(k mxKnownBug) bool { return k.cells(c) && regexp.MustCompile(k.viol).MatchString(v) })
		if i < 0 {
			unknown = append(unknown, v)
			continue
		}
		sum.known(i)
		if !slices.Contains(whys, mxKnown[i].why) {
			whys = append(whys, mxKnown[i].why)
		}
	}
	sum.add("FAIL", c, unknown)
	switch {
	case len(unknown) > 0:
		t.Errorf("cell %s\nviolations:\n  %s\npasses:\n  %s", c, strings.Join(r.violations, "\n  "), strings.Join(r.log, "\n  "))
	case len(whys) > 0:
		t.Skip("known: " + strings.Join(whys, "; "))
	}
}
