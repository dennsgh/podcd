package reconciler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/podcd/podcd/pkg/model"
	"github.com/podcd/podcd/pkg/planner"
	"github.com/podcd/podcd/pkg/renderer"
	"github.com/podcd/podcd/pkg/runtime"
	"github.com/podcd/podcd/pkg/state"
)

// mxHost is a fake podman or docker host for the state matrix. Each runtime call changes the host the way the
// real runtime does where the matrix depends on it: subnets clash, a network in use cannot be removed, podman's
// Requires= stops the pods of a network whose service stops, an apply stops, writes, starts and rolls back.
type mxHost struct {
	docker bool
	rend   *renderer.Renderer
	apps   map[string]*mxApp
	nets   map[string]*mxNet

	outcome     map[string]string // by spec hash: ok, fail-pre, rolled-back, restore-failed, cancelled
	crashes     map[string]bool   // by spec hash: the version crash-loops once started
	broken      map[string]bool   // by spec hash: the version does not start
	canceled    map[string]bool   // a cancelled outcome fires once per version
	cancel      func()            // cancels the running pass
	onNet       func(name string) // called as a network change or removal starts, after the pass inspected the host
	onStop      func(name string) // called after the runtime checked the network again, before it stops anything
	inspectErr  error             // what Inspect fails with
	failCreates int               // how many network creations to come the runtime refuses

	calls      []string     // this pass's runtime calls, for the pass log
	probed     []string     // this pass's health probes
	applies    []mxApplyRec // this pass's applies
	heldNets   []string     // the networks the runtime held this pass
	netStops   []mxStop     // this pass's stops by a network operation: nothing planned them for the app itself
	violations []string     // what the host saw that breaks an invariant
}

type mxApp struct {
	unit     []byte // nil: no unit (or docker record) file
	unit2    []byte // a second unit file naming the same app: a conflict; it is the one systemd runs
	manifest []byte // nil: no file; empty: an empty file
	foreign  bool   // the unit was not written by podcd; its containers carry no podcd label
	labelled bool   // foreign, but its containers carry podcd's labels
	ctr      *mxCtr // nil: no containers
	marker   *mxMarker
	bad      bool // podman: a marker moved aside as bad
}

// mxCtr is an app's containers: the version they run, their state, and the networks (by generation) they joined.
type mxCtr struct {
	spec   string
	state  string // running, restarting (crash loop), exited
	nets   map[string]int
	orphan bool // no unit runs them: their unit file is gone and systemd forgot it
}

type mxMarker struct {
	unit, manifest []byte
	newUnit        []byte // the unit the update writes; nil in a version 1 marker
	wasRunning     bool
	corrupt        bool // not a marker podcd can read
}

type mxNet struct {
	foreign  bool // the unit was not written by podcd
	unit     []byte
	subnet   string // the network's, once created
	internal bool   // the network's, once created
	exists   bool
	gen      int
}

// mxStop is an app a network operation stopped, and the networks it was on.
type mxStop struct {
	app, op string
	nets    []string
}

type mxApplyRec struct {
	app, spec, ranBefore string
	err                  error
}

func newMxHost(docker bool) *mxHost {
	return &mxHost{docker: docker, rend: &renderer.Renderer{UnitDir: "/units", KubeDir: "/kube"},
		apps: map[string]*mxApp{}, nets: map[string]*mxNet{}, outcome: map[string]string{}, crashes: map[string]bool{}, broken: map[string]bool{}, canceled: map[string]bool{}}
}

// unitNetworks names the managed networks a unit joins, as Quadlet reads its Network= lines.
func unitNetworks(unit []byte) []string {
	var out []string
	for _, l := range strings.Split(string(unit), "\n") {
		if f, ok := strings.CutPrefix(strings.TrimSpace(l), "Network="); ok {
			if n, ok := renderer.NetworkFromFileName(f); ok {
				out = append(out, n)
			}
		}
	}
	return out
}

func (h *mxHost) runningOn(net string) []string {
	var out []string
	for _, name := range slices.Sorted(maps.Keys(h.apps)) {
		if c := h.apps[name].ctr; c != nil && c.state != "exited" {
			if _, ok := c.nets[net]; ok {
				out = append(out, name)
			}
		}
	}
	return out
}

func (h *mxHost) subnetErr(name, subnet string) error {
	for other, n := range h.nets {
		if other != name && n.exists && subnet != "" && n.subnet == subnet {
			if h.docker {
				return fmt.Errorf("creating network %s: Error response from daemon: Pool overlaps with other one on this address space", name)
			}
			return fmt.Errorf("subnet %s is already used on the host or by another config", subnet)
		}
	}
	return nil
}

// createNet creates a network with the settings of its unit.
func (h *mxHost) createNet(name string) error {
	n := h.nets[name]
	if renderer.ParseMarkers(n.unit).Managed {
		n.subnet, n.internal = planner.OnDiskSubnet(n.unit), strings.Contains(string(n.unit), "\nInternal=true\n")
	}
	if h.failCreates > 0 {
		h.failCreates--
		return errors.New("injected: the runtime refuses to create the network")
	}
	if err := h.subnetErr(name, n.subnet); err != nil {
		return err
	}
	n.exists = true
	n.gen++
	return nil
}

// start runs an app's version from its unit; its networks must exist, or (podman) their service creates them.
func (h *mxHost) start(name string, unit, manifest []byte) error {
	a := h.apps[name]
	if len(manifest) == 0 {
		return errors.New("playing the manifest: no documents to play")
	}
	m := renderer.ParseMarkers(unit)
	if h.broken[m.SpecHash] {
		return errors.New("injected: the version does not start")
	}
	nets := map[string]int{}
	for _, n := range unitNetworks(unit) {
		net := h.nets[n]
		switch {
		case net != nil && net.exists:
		case h.docker:
			return fmt.Errorf("network %s declared as external, but could not be found", n)
		case net == nil || net.unit == nil:
			return fmt.Errorf("Unit %s not found", renderer.NetworkServiceName(n))
		default: // Requires= starts the network's service first
			if err := h.createNet(n); err != nil {
				return fmt.Errorf("dependency %s failed: %w", renderer.NetworkServiceName(n), err)
			}
		}
		nets[n] = h.nets[n].gen
	}
	st := "running"
	if h.crashes[m.SpecHash] {
		st = "restarting"
	}
	a.ctr = &mxCtr{spec: m.SpecHash, state: st, nets: nets}
	return nil
}

// stop is systemctl stop (podman: kube down removes the pod) or docker stop.
func (h *mxHost) stop(name string) {
	a := h.apps[name]
	if a == nil || a.ctr == nil || a.ctr.orphan {
		return
	}
	if h.docker {
		a.ctr.state = "exited"
		return
	}
	a.ctr = nil
}

// owned: podcd's ownership is established, by its own unit file or a valid update marker; labels alone are not.
func (a *mxApp) owned() bool {
	return !a.foreign && a.unit2 == nil && (a.unit != nil && renderer.ParseMarkers(a.unit).Managed || a.marker != nil && !a.marker.corrupt)
}

// unowned: something of the app is on the host, but podcd's ownership of it is not established, or its marker
// matches neither the unit it replaced nor the one it wrote.
func (a *mxApp) unowned() bool {
	return a != nil && (!a.owned() && (a.unit != nil || a.ctr != nil || a.marker != nil || a.bad) || a.recoveryConflict())
}

func (a *mxApp) recoveryConflict() bool {
	m := a.marker
	return m != nil && !m.corrupt && a.unit != nil && !bytes.Equal(a.unit, m.unit) && (m.newUnit == nil || !bytes.Equal(a.unit, m.newUnit))
}

func (h *mxHost) untouchable(op, name string) error {
	if a := h.apps[name]; a.unowned() {
		h.violations = append(h.violations, fmt.Sprintf("inv2: %s touched %s, whose ownership is not established", op, name))
		return fmt.Errorf("%s %s: refused by the fake host", op, name)
	}
	return nil
}

func (h *mxHost) Name() string                             { return map[bool]string{false: "podman", true: "docker"}[h.docker] }
func (h *mxHost) Available(context.Context) (bool, string) { return true, "" }
func (h *mxHost) PruneImages(context.Context) (int, error) { return 0, nil }
func (h *mxHost) Login(context.Context, string, string, string) error {
	return nil
}
func (h *mxHost) Logs(context.Context, string, int) (string, error) { return "", nil }

func (h *mxHost) Inspect(context.Context) (model.ActualState, error) {
	if h.inspectErr != nil {
		return model.ActualState{}, h.inspectErr
	}
	st := model.ActualState{Runtime: h.Name(), Apps: map[string]model.ActualApp{}, Networks: map[string]model.ActualNetwork{}}
	for name, a := range h.apps {
		cur := model.ActualApp{Name: name, Managed: a.marker != nil && !a.marker.corrupt && !h.docker, UnitName: renderer.ServiceName(name), UnitState: model.UnitMissing}
		if a.unit != nil {
			m := renderer.ParseMarkers(a.unit)
			cur = model.ActualApp{Name: name, Managed: m.Managed, UnitFile: "/units/" + renderer.KubeFileName(name), UnitFileHash: model.HashBytes(a.unit),
				UnitContent: a.unit, SpecHash: m.SpecHash, UnitName: renderer.ServiceName(name), UnitState: model.UnitInactive}
			if m.Managed {
				if a.manifest == nil || model.HashBytes(a.manifest) != m.ManifestHash {
					cur.UnitFileHash = "manifest-drift:" + cur.UnitFileHash
				}
				cur.ManifestContent = a.manifest
			}
			if a.unit2 != nil { // the first file's content is kept, the second's appended
				cur.Conflict = fmt.Sprintf("two unit files: %s and /units/podcd-%s2.kube. Remove one", cur.UnitFile, name)
				cur.UnitContent = slices.Concat(a.unit, []byte("\n"), a.unit2)
			}
		}
		if a.bad {
			cur.Leftovers = []string{"update marker /kube/." + name + ".update.bad, which podcd moved aside (podcd restores nothing from it. It may hold the only copy of the previous manifest and its secrets. Keep what you still need, then delete it)"}
		}
		if a.marker != nil && !h.docker {
			cur.UnitFileHash, cur.PreviousUnit = model.InterruptedUpdate+cur.UnitFileHash, a.marker.unit
			if a.recoveryConflict() && cur.Conflict == "" {
				cur.Conflict = "recovery conflict: update marker /kube/." + name + ".update matches neither the unit it replaced nor the one it wrote. Remove the marker, or restore the unit by hand"
			}
		}
		if c := a.ctr; c != nil && (!a.foreign || a.labelled) {
			state := c.state
			if state == "restarting" && !h.docker {
				state = "exited"
			}
			cur.Containers = []model.ContainerStatus{{Name: name, State: state}}
			switch {
			case h.docker && c.state == "running":
				cur.UnitState = model.UnitActive
			case h.docker && c.state == "restarting":
				cur.UnitState = model.UnitRestarting // as docker.go's unitStateOf maps it
			case h.docker:
				cur.UnitState = model.UnitInactive
			case c.orphan:
			case c.state == "running":
				cur.UnitState = model.UnitActive
			case c.state == "restarting": // deactivating between two attempts too, as podman.go's unitStateOf maps it
				cur.UnitState, cur.UnitRestarts = model.UnitRestarting, 3
			}
		}
		if a.unit == nil && a.ctr == nil && a.marker == nil && !a.bad || a.foreign && !a.labelled && a.unit == nil {
			continue // nothing, or a container podman cannot tell from any other: no unit, no label
		}
		st.Apps[name] = cur
	}
	runtime.CheckOwnership(st)
	for name, n := range h.nets {
		if n.unit == nil {
			continue // no unit: not podcd's, whatever its labels say
		}
		cur := model.ActualNetwork{Name: name, Managed: !n.foreign, UnitState: model.UnitInactive, Exists: n.exists}
		cur.UnitFile, cur.UnitFileHash, cur.UnitContent = "/units/"+renderer.NetworkFileName(name), model.HashBytes(n.unit), n.unit
		cur.SpecHash = renderer.ParseMarkers(n.unit).SpecHash
		if n.exists {
			cur.UnitState, cur.Subnets = model.UnitActive, []string{n.subnet}
		}
		// As ps --all tells: every container on the network but those of an application whose ownership is established.
		for _, app := range slices.Sorted(maps.Keys(h.apps)) {
			if c := h.apps[app].ctr; c != nil && !st.Apps[app].Managed {
				if _, on := c.nets[name]; on {
					cur.Attached = append(cur.Attached, app)
				}
			}
		}
		st.Networks[name] = cur
	}
	return st, nil
}

func (h *mxHost) Apply(ctx context.Context, app model.Application) (err error) {
	h.calls = append(h.calls, "apply "+app.Name+" "+model.ShortRev(app.SpecHash()))
	if err := h.untouchable("apply", app.Name); err != nil {
		return err
	}
	a := h.apps[app.Name]
	if a == nil {
		a = &mxApp{}
		h.apps[app.Name] = a
	}
	rec := mxApplyRec{app: app.Name, spec: app.SpecHash()}
	if a.ctr != nil && a.ctr.state != "exited" {
		rec.ranBefore = a.ctr.spec
	}
	defer func() { rec.err = err; h.applies = append(h.applies, rec) }()
	u, err := h.rend.Render(app)
	if err != nil {
		return err
	}
	out := h.outcome[rec.spec]
	if out == "cancelled" {
		if h.canceled[rec.spec] {
			out = "ok"
		} else {
			h.canceled[rec.spec] = true
			h.cancel() // SIGTERM while the start runs
		}
	}
	defer func() { // runs last: an apply that moves a marker aside warns, and that one stays
		if err == nil {
			a.bad = false
		}
	}()
	if m := a.marker; m != nil && m.corrupt { // podman: moved aside, the apply goes on and warns
		a.marker, a.bad = nil, true
		defer func() {
			if err == nil {
				err = mxWarning{fmt.Errorf("update marker /kube/.%[1]s.update: not a marker this podcd wrote. podcd moved it to /kube/.%[1]s.update.bad and does not restore its version", app.Name)}
			}
		}()
	}
	carried, restored := false, false // podman: the marker's version is back on disk but did not start; the marker stays until a version runs
	if m := a.marker; m != nil {      // podman: an update cut short; its version goes back first
		h.stop(app.Name)
		a.unit, a.manifest, a.marker = m.unit, m.manifest, nil
		if m.wasRunning {
			if recoverErr := h.start(app.Name, a.unit, a.manifest); recoverErr != nil {
				if !h.broken[renderer.ParseMarkers(a.unit).SpecHash] { // one that does not start on its own is no fault of podcd's
					h.violations = append(h.violations, fmt.Sprintf("inv3: the version an interrupted update of %s replaced cannot start again: %v", app.Name, recoverErr))
				}
				a.marker, carried = m, true
				defer func() {
					if err != nil {
						err = mxRecovery{fmt.Errorf("restoring the version that an interrupted update of %s replaced: %w\n%w", app.Name, recoverErr, err)}
					}
					if err == nil || restored {
						a.marker = nil
					}
				}()
			}
		}
	}
	if out == "fail-pre" {
		return fmt.Errorf("pulling %s for %s: injected: manifest unknown", app.Image, app.Name)
	}
	oldUnit, oldManifest := bytes.Clone(a.unit), bytes.Clone(a.manifest)
	hasOld := a.manifest != nil
	wasRunning := false
	if h.docker { // an empty manifest is no previous version
		hasOld = hasOld && a.unit != nil && len(a.manifest) > 0
	} else if hasOld {
		wasRunning = a.unit != nil && len(a.manifest) > 0 && (carried || a.ctr != nil && !a.ctr.orphan && a.ctr.state != "exited") // podman: only a runnable version starts again
		h.stop(app.Name)
	}
	a.unit, a.manifest = u.Content, u.Manifest
	a.ctr = nil // podman: kube play --replace takes even orphans down; docker: compose up recreates them
	var startErr error
	switch out {
	case "rolled-back", "restore-failed", "cancelled":
		startErr = fmt.Errorf("starting %s: injected: exit status 1", u.ServiceName)
	default:
		if startErr = h.start(app.Name, a.unit, a.manifest); startErr != nil {
			startErr = fmt.Errorf("starting %s: %w", u.ServiceName, startErr)
		}
	}
	if startErr == nil {
		return nil
	}
	if out == "cancelled" {
		startErr = errors.Join(startErr, ctx.Err())
	}
	down := fmt.Errorf("%w\nrestoring the previous version: no runnable version on disk, so %s is down", startErr, app.Name)
	if !hasOld {
		a.ctr = nil
		if h.docker && (oldManifest != nil || oldUnit != nil) {
			return down
		}
		return startErr
	}
	a.ctr = nil
	a.unit, a.manifest = oldUnit, oldManifest
	if out == "restore-failed" {
		return fmt.Errorf("%w\nrestoring the previous version: injected: restore failed", startErr)
	}
	if h.docker || wasRunning { // docker's restore always plays the old manifest
		if err := h.start(app.Name, a.unit, a.manifest); err != nil {
			return fmt.Errorf("%w\nrestoring the previous version: %w", startErr, err)
		}
		restored = true
		return mxRolledBack{fmt.Errorf("%w\nthe previous version runs again", startErr)}
	}
	restored = true
	if oldUnit == nil || len(oldManifest) == 0 { // podman: the files go back, but they cannot run
		return down
	}
	return mxRolledBack{fmt.Errorf("%w\npodcd restored the previous version, which stays stopped as it was", startErr)}
}

type mxRolledBack struct{ error }

type mxWarning struct{ error }

func (e mxWarning) Is(target error) bool { return target == runtime.ErrWarning }

type mxRecovery struct{ error }

func (e mxRecovery) Is(target error) bool { return target == runtime.ErrRecovery }
func (e mxRecovery) Unwrap() error        { return e.error }

func (e mxRolledBack) Is(target error) bool { return target == runtime.ErrRolledBack }
func (e mxRolledBack) Unwrap() error        { return e.error }

func (h *mxHost) Remove(_ context.Context, name string) error {
	h.calls = append(h.calls, "remove "+name)
	if err := h.untouchable("remove", name); err != nil {
		return err
	}
	delete(h.apps, name)
	return nil
}

func (h *mxHost) Restart(_ context.Context, name string) error {
	h.calls = append(h.calls, "restart "+name)
	if err := h.untouchable("restart", name); err != nil {
		return err
	}
	a := h.apps[name]
	if m := a.marker; m != nil && m.corrupt { // podman: moved aside; the unit on disk, if any, restarts
		a.marker, a.bad = nil, true
		warn := mxWarning{fmt.Errorf("update marker /kube/.%[1]s.update: not a marker this podcd wrote. podcd moved it to /kube/.%[1]s.update.bad and does not restore its version", name)}
		if a.unit == nil {
			return warn
		}
		if err := h.Restart(context.Background(), name); err != nil {
			return err
		}
		return warn
	}
	if m := a.marker; m != nil { // podman: an update cut short; its version goes back as it was
		h.stop(name)
		a.unit, a.manifest = m.unit, m.manifest
		if m.wasRunning {
			if err := h.start(name, a.unit, a.manifest); err != nil {
				return mxRecovery{fmt.Errorf("restoring the version that an interrupted update of %s replaced: %w", name, err)}
			}
		}
		a.marker = nil
		return nil
	}
	switch {
	case a == nil || a.unit == nil && !h.docker:
		return fmt.Errorf("Unit %s not found", renderer.ServiceName(name))
	case a.manifest == nil || a.unit == nil:
		return fmt.Errorf("restarting %s: no manifest", name)
	}
	h.stop(name)
	a.ctr = nil
	return h.start(name, a.unit, a.manifest)
}

func (h *mxHost) Health(_ context.Context, app model.Application) (model.Health, error) {
	h.probed = append(h.probed, app.Name)
	hl := model.Health{App: app.Name, Status: model.HealthHealthy, CheckedAt: time.Now()}
	switch a := h.apps[app.Name]; {
	case a == nil || a.ctr == nil:
		hl.Status, hl.Message = model.HealthUnhealthy, "not running"
	case a.ctr.state == "restarting":
		hl.Status, hl.Message = model.HealthUnhealthy, "crash-looping (injected)"
	case a.ctr.state != "running":
		hl.Status, hl.Message = model.HealthUnhealthy, a.ctr.state
	}
	return hl, nil
}

// stopDependents is podman's Requires=: stopping a network's service stops the units that require it.
func (h *mxHost) stopDependents(net string) []string {
	if h.docker {
		return nil
	}
	var stopped []string
	for _, name := range h.runningOn(net) {
		if a := h.apps[name]; !a.ctr.orphan {
			if a.unowned() {
				h.violations = append(h.violations, fmt.Sprintf("inv2: stopping network %s stopped %s, whose ownership is not established", net, name))
			}
			h.netStops = append(h.netStops, mxStop{name, h.calls[len(h.calls)-1], slices.Sorted(maps.Keys(a.ctr.nets))})
			h.stop(name)
			stopped = append(stopped, name)
		}
	}
	return stopped
}

// stopLabelled is docker stop of podcd's labelled containers on a network, orphans too.
func (h *mxHost) stopLabelled(net string) []string {
	var stopped []string
	for _, name := range h.runningOn(net) {
		if a := h.apps[name]; !a.foreign {
			if a.unowned() {
				h.violations = append(h.violations, fmt.Sprintf("inv2: stopping network %s stopped %s, whose ownership is not established", net, name))
			}
			h.netStops = append(h.netStops, mxStop{name, h.calls[len(h.calls)-1], slices.Sorted(maps.Keys(a.ctr.nets))})
			a.ctr.state = "exited"
			stopped = append(stopped, name)
		}
	}
	return stopped
}

// attach puts a container that is not podcd's, stray, on a network the host has.
func (h *mxHost) attach(network string) {
	if n := h.nets[network]; n != nil && n.exists && h.apps["stray"] == nil {
		h.apps["stray"] = &mxApp{foreign: true, ctr: &mxCtr{spec: "stray", state: "running", nets: map[string]int{network: n.gen}, orphan: true}}
	}
}

// recheck is runtime.RecheckNetwork, and records the network it holds.
func (h *mxHost) recheck(ctx context.Context, network string) error {
	err := runtime.RecheckNetwork(ctx, h, network)
	if held := (*runtime.NetworkHeldError)(nil); errors.As(err, &held) {
		h.heldNets = append(h.heldNets, network)
	}
	return err
}

func (h *mxHost) ApplyNetwork(ctx context.Context, net model.Network) error {
	h.calls = append(h.calls, "apply network "+net.Name)
	u, err := h.rend.RenderNetwork(net)
	if err != nil {
		return err
	}
	n := h.nets[net.Name]
	if n == nil {
		n = &mxNet{}
		h.nets[net.Name] = n
	}
	if n.foreign {
		h.violations = append(h.violations, "inv2: apply network touched "+net.Name+", whose unit is foreign")
		return fmt.Errorf("network %s: refused by the fake host", net.Name)
	}
	if h.onNet != nil {
		h.onNet(net.Name)
	}
	recreate, old := n.unit != nil, n.unit
	if recreate { // before anything is written, as both runtimes do
		if err := h.recheck(ctx, net.Name); err != nil {
			return err
		}
	}
	if h.onStop != nil {
		h.onStop(net.Name)
	}
	n.unit = u.Content                // written before the stop, as both runtimes do
	failed := func(err error) error { // a recreate that fails puts the previous network back from the old unit, and checks it
		if err == nil || !recreate {
			return err
		}
		n.unit = old
		if !n.exists {
			if rerr := h.createNet(net.Name); rerr != nil {
				return fmt.Errorf("%w; %w: %w", err, runtime.ErrNetworkLost, rerr)
			}
		}
		return fmt.Errorf("%w. podcd restored the previous network", err)
	}
	if h.docker {
		if n.exists {
			if !recreate {
				return nil
			}
			h.stopLabelled(net.Name)
			if users := h.runningOn(net.Name); len(users) > 0 {
				return failed(fmt.Errorf("removing network %s so it can be recreated: Error response from daemon: network %s has active endpoints", net.Name, net.Name))
			}
			n.exists = false
		}
		return failed(h.createNet(net.Name))
	}
	if recreate {
		h.stopDependents(net.Name)
		if users := h.runningOn(net.Name); len(users) > 0 {
			return failed(fmt.Errorf("removing network %s so it can be recreated: network %s is being used by %s", net.Name, net.Name, strings.Join(users, ", ")))
		}
		n.exists = false
	}
	if n.exists { // --ignore adopts it, subnet and all
		return nil
	}
	if err := h.createNet(net.Name); err != nil {
		return failed(fmt.Errorf("starting %s: %w", u.ServiceName, err))
	}
	return nil
}

func (h *mxHost) StartNetwork(_ context.Context, net model.Network) error {
	h.calls = append(h.calls, "start network "+net.Name)
	if h.onNet != nil {
		h.onNet(net.Name)
	}
	if h.nets[net.Name].exists {
		return nil
	}
	h.stopDependents(net.Name) // the service of a network that is gone is still active: it is stopped first
	return h.createNet(net.Name)
}

func (h *mxHost) RemoveNetwork(ctx context.Context, name string) error {
	h.calls = append(h.calls, "remove network "+name)
	n := h.nets[name]
	if n == nil {
		return nil
	}
	if n.foreign {
		h.violations = append(h.violations, "inv2: remove network touched "+name+", whose unit is foreign")
		return fmt.Errorf("network %s: refused by the fake host", name)
	}
	if h.onNet != nil {
		h.onNet(name)
	}
	if err := h.recheck(ctx, name); err != nil {
		return err
	}
	for _, app := range h.runningOn(name) {
		if h.apps[app].unowned() {
			h.violations = append(h.violations, fmt.Sprintf("inv2: remove network touched %s, which %s, whose ownership is not established, uses", name, app))
		}
	}
	stopped := h.stopDependents(name)
	if h.docker && n.exists {
		stopped = h.stopLabelled(name)
	}
	for _, app := range stopped {
		h.violations = append(h.violations, fmt.Sprintf("inv4: removing network %s stopped %s's running version, which uses it", name, app))
	}
	if users := h.runningOn(name); len(users) > 0 && n.exists { // the unit stays until the network is gone
		if h.docker {
			return fmt.Errorf("removing network %s: Error response from daemon: error while removing network: network %s has active endpoints", name, name)
		}
		return fmt.Errorf("removing network %s: network %s is being used by %s", name, name, strings.Join(users, ", "))
	}
	delete(h.nets, name)
	return nil
}

// lostNetworks lists the running apps attached to a network that is gone or was recreated since they joined.
func (h *mxHost) lostNetworks() []string {
	var out []string
	for _, name := range slices.Sorted(maps.Keys(h.apps)) {
		c := h.apps[name].ctr
		if c == nil || c.state == "exited" {
			continue
		}
		for _, n := range slices.Sorted(maps.Keys(c.nets)) {
			if net := h.nets[n]; net == nil || !net.exists || net.gen != c.nets[n] {
				out = append(out, name+" on "+n)
			}
		}
	}
	return out
}

// snapshot is the host as a comparable string, for fixed points and the pass log.
func (h *mxHost) snapshot() string {
	var b strings.Builder
	short := func(p []byte) string {
		if p == nil {
			return "-"
		}
		return model.ShortRev(model.HashBytes(p))
	}
	for _, name := range slices.Sorted(maps.Keys(h.apps)) {
		a := h.apps[name]
		fmt.Fprintf(&b, "%s unit=%s manifest=%s", name, short(a.unit), short(a.manifest))
		if a.unit2 != nil {
			b.WriteString(" unit2")
		}
		if c := a.ctr; c != nil {
			fmt.Fprintf(&b, " runs=%s/%s nets=%v", model.ShortRev(c.spec), c.state, c.nets)
		}
		if a.marker != nil {
			b.WriteString(" marker")
		}
		if a.bad {
			b.WriteString(" marker.bad")
		}
		b.WriteString("; ")
	}
	for _, name := range slices.Sorted(maps.Keys(h.nets)) {
		n := h.nets[name]
		fmt.Fprintf(&b, "net %s unit=%s subnet=%s internal=%v exists=%v gen=%d; ", name, short(n.unit), n.subnet, n.internal, n.exists, n.gen)
	}
	return b.String()
}

// mxStore is an in-memory state.json whose clock can be moved: advance ages every recorded attempt.
type mxStore struct{ data []byte }

func (s *mxStore) Path() string { return "state.json" }
func (s *mxStore) Save(st state.State) error {
	var err error
	s.data, err = json.Marshal(st)
	return err
}
func (s *mxStore) Load() (state.State, error) {
	st := state.State{Version: state.Version, Applications: map[string]state.AppRecord{}}
	if s.data != nil {
		if err := json.Unmarshal(s.data, &st); err != nil {
			return st, err
		}
	}
	if st.Applications == nil {
		st.Applications = map[string]state.AppRecord{}
	}
	return st, nil
}

func (s *mxStore) advance(d time.Duration) {
	st, _ := s.Load()
	for name, rec := range st.Applications {
		if o := rec.OutOfSync; o != nil {
			if at, err := time.Parse(time.RFC3339, o.At); err == nil {
				o.At = at.Add(-d).UTC().Format(time.RFC3339)
			}
		}
		st.Applications[name] = rec
	}
	for name, rec := range st.Networks {
		if at, err := time.Parse(time.RFC3339, rec.At); err == nil {
			rec.At = at.Add(-d).UTC().Format(time.RFC3339)
		}
		st.Networks[name] = rec
	}
	_ = s.Save(st)
}
