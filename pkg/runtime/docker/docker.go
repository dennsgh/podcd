// Package docker runs applications as Compose projects on a Docker daemon.
//
// The renderer's unit is still written, as the record of what was applied, so
// the planner diffs it exactly as for podman. What runs is a Compose project
// built from the played manifest (see compose.go).
package docker

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/podcd/podcd/internal/atomicfile"
	"github.com/podcd/podcd/internal/subprocess"
	"github.com/podcd/podcd/pkg/config"
	"github.com/podcd/podcd/pkg/model"
	"github.com/podcd/podcd/pkg/renderer"
	"github.com/podcd/podcd/pkg/runtime"
)

// notThisConfig ends what Inspect says of containers no unit of this configuration names: nothing here tells whose
// they are, so no removal is suggested.
const notThisConfig = " (they may belong to another podcd configuration. Find the one that owns them before you remove anything)"

// How long WaitHealthy keeps asking after a change is applied.
var (
	waitRetries  = 15
	waitInterval = 2 * time.Second
	// waitSettle is how long WaitHealthy waits before its first verdict: a version that exits on start runs at first.
	waitSettle = 2 * time.Second
	// restartWindow: a container restarted and started less than this ago is restarting, not healthy. The restart count is cumulative.
	restartWindow = 30 * time.Second
)

// labelNetwork marks podcd-created networks, as in the podman runtime.
const labelNetwork = "io.podcd.network"

// Options configures a Runtime.
type Options struct {
	// UnitDir holds the applied-unit records and project directories; never a Quadlet directory.
	UnitDir string
	// KubeDir holds the played manifests. It can contain resolved secrets.
	KubeDir string

	// DockerBin defaults to "docker" on PATH. Compose is used through it.
	DockerBin string
	// PauseImage is what the pod's infra container runs.
	PauseImage string

	// Timeout bounds any single docker invocation.
	Timeout time.Duration
}

// DefaultPauseImage is the infra container's image when none is configured.
const DefaultPauseImage = "registry.k8s.io/pause:3.10"

// Runtime is the Docker + Compose implementation.
type Runtime struct {
	unitDir    string
	docker     string
	pauseImage string
	timeout    time.Duration

	rend *renderer.Renderer

	// exec runs one process: the seam a test replaces with recorded output.
	exec func(context.Context, subprocess.Command) (string, error)
	// stage and commit write an application's files; tests replace them to fail a step.
	stage  func(path string, data []byte, mode os.FileMode) (*atomicfile.Staged, error)
	commit func(*atomicfile.Staged) error
	// settle is how long a rollback watches the previous version after its start before it reports it running.
	settle time.Duration
}

// New returns a Docker runtime keeping its records under opts.UnitDir.
func New(opts Options) *Runtime {
	return &Runtime{
		unitDir:    opts.UnitDir,
		docker:     cmp.Or(opts.DockerBin, "docker"),
		pauseImage: cmp.Or(opts.PauseImage, DefaultPauseImage),
		timeout:    cmp.Or(opts.Timeout, 5*time.Minute),
		rend:       &renderer.Renderer{UnitDir: opts.UnitDir, KubeDir: opts.KubeDir},
		exec:       subprocess.Run,
		stage:      atomicfile.Stage,
		commit:     (*atomicfile.Staged).Commit,
		settle:     2 * time.Second,
	}
}

// Renderer is what this runtime records with, so the planner compares the same bytes.
func (r *Runtime) Renderer() *renderer.Renderer { return r.rend }

// Name implements runtime.Runtime.
func (r *Runtime) Name() string { return "docker" }

// Available reports whether a Docker daemon with Compose can be reached.
func (r *Runtime) Available(ctx context.Context) (bool, string) {
	if _, err := exec.LookPath(r.docker); err != nil {
		return false, fmt.Sprintf("docker is not installed (%v)", err)
	}
	if _, err := r.dockerRun(ctx, "version", "--format", "{{.Server.Version}}"); err != nil {
		return false, "no docker daemon: " + err.Error()
	}
	if _, err := r.dockerRun(ctx, "compose", "version", "--short"); err != nil {
		return false, "docker compose is not installed: " + err.Error()
	}
	return true, ""
}

// projectDir is where an application's compose file and mounted files live.
func (r *Runtime) projectDir(app string) string { return filepath.Join(r.unitDir, app) }

// composePath is the compose file for an application.
func (r *Runtime) composePath(app string) string {
	return filepath.Join(r.projectDir(app), "compose.yaml")
}

// Inspect reads the records on disk and what Docker has running.
func (r *Runtime) Inspect(ctx context.Context) (model.ActualState, error) {
	state := model.ActualState{Runtime: r.Name(), Apps: map[string]model.ActualApp{}, Networks: map[string]model.ActualNetwork{}}

	entries, err := os.ReadDir(r.unitDir)
	if err != nil && !os.IsNotExist(err) {
		return state, fmt.Errorf("reading %s: %w", r.unitDir, err)
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		path := filepath.Join(r.unitDir, e.Name())
		if name, ok := renderer.AppFromFileName(e.Name()); ok {
			content, err := os.ReadFile(path)
			if err != nil {
				return state, fmt.Errorf("reading %s: %w", path, err)
			}
			m := renderer.ParseMarkers(content)
			if m.App != "" {
				name = m.App
			}
			if prev, ok := state.Apps[name]; ok { // the networks of both count
				prev.Conflict = fmt.Sprintf("two unit files: %s and %s. Remove one", prev.UnitFile, path)
				prev.UnitContent = slices.Concat(prev.UnitContent, []byte("\n"), content)
				state.Apps[name] = prev
				continue
			}
			cur := model.ActualApp{
				Name:         name,
				Managed:      m.Managed,
				UnitFile:     path,
				UnitFileHash: model.HashBytes(content),
				UnitContent:  content,
				SpecHash:     m.SpecHash,
				UnitName:     projectName(name),
				UnitState:    model.UnitInactive,
			}
			// The record is only as current as the manifest it stands for.
			if m.Managed {
				data, err := os.ReadFile(r.rend.ManifestPath(name))
				if err != nil || model.HashBytes(data) != m.ManifestHash {
					cur.UnitFileHash = "manifest-drift:" + cur.UnitFileHash
				}
				cur.ManifestContent = data
			}
			state.Apps[name] = cur
			continue
		}
		if name, ok := renderer.NetworkFromFileName(e.Name()); ok {
			content, err := os.ReadFile(path)
			if err != nil {
				return state, fmt.Errorf("reading %s: %w", path, err)
			}
			m := renderer.ParseMarkers(content)
			if m.Network != "" {
				name = m.Network
			}
			if prev, ok := state.Networks[name]; ok {
				prev.Conflict = fmt.Sprintf("two unit files: %s and %s. Remove one", prev.UnitFile, path)
				state.Networks[name] = prev
				continue
			}
			state.Networks[name] = model.ActualNetwork{
				Name:         name,
				Managed:      m.Managed,
				UnitFile:     path,
				UnitFileHash: model.HashBytes(content),
				UnitContent:  content,
				SpecHash:     m.SpecHash,
				UnitState:    model.UnitInactive,
			}
		}
	}

	// Labelled containers without a record are reported, but labels name no podcd instance: they establish no
	// ownership.
	containers, err := r.listContainers(ctx, "")
	if err != nil {
		return state, err
	}
	for app, all := range containers {
		cur, ok := state.Apps[app]
		if !ok {
			cur = model.ActualApp{Name: app, UnitName: projectName(app), UnitState: model.UnitMissing}
		}
		if cur.UnitFile == "" {
			names := make([]string, 0, len(all))
			for _, c := range all {
				names = append(names, c.name)
			}
			cur.Leftovers = append(cur.Leftovers, fmt.Sprintf("containers %s of project %s"+notThisConfig, strings.Join(names, ", "), projectName(app)))
		}
		cur.UnitState, cur.SubState = unitStateOf(all)
		if c := workload(all); len(c) > 0 {
			cur.ContainerID = c[0].id
			cur.ContainerImage = c[0].image
			cur.ContainerState = c[0].state
			for _, w := range c {
				cur.Containers = append(cur.Containers, model.ContainerStatus{Name: w.name, State: w.state, Health: w.health})
			}
		}
		state.Apps[app] = cur
	}
	runtime.CheckOwnership(state)

	existing, err := r.listNetworks(ctx)
	if err != nil {
		return state, err
	}
	// A network without a record here is not this config's, whatever its labels say.
	for name := range existing {
		if cur, ok := state.Networks[name]; ok {
			cur.Exists = true
			cur.UnitState = model.UnitActive
			state.Networks[name] = cur
		}
	}
	r.readSubnets(ctx, state)
	return state, r.readAttached(ctx, state)
}

// readAttached records, per network, the containers no application this config manages owns.
func (r *Runtime) readAttached(ctx context.Context, state model.ActualState) error {
	out, err := r.dockerRun(ctx, "ps", "--all", "--format", "{{json .}}")
	if err != nil {
		return fmt.Errorf("listing the containers on each network: %w", err)
	}
	for _, line := range strings.Split(out, "\n") {
		var c struct{ Names, Networks, Labels string }
		if strings.TrimSpace(line) == "" {
			continue
		}
		if err := json.Unmarshal([]byte(line), &c); err != nil {
			return fmt.Errorf("parsing docker ps output: %w", err)
		}
		if state.Apps[parseLabels(c.Labels)[config.LabelApp]].Managed {
			continue
		}
		for _, n := range strings.Split(c.Networks, ",") {
			if net, ok := state.Networks[n]; ok {
				net.Attached = append(net.Attached, c.Names)
				slices.Sort(net.Attached)
				state.Networks[n] = net
			}
		}
	}
	return nil
}

// readSubnets fills the subnets of the recorded networks docker has. A network that went in between is left
// without: the planner then compares the record alone.
func (r *Runtime) readSubnets(ctx context.Context, state model.ActualState) {
	var names []string
	for _, n := range state.NetworkNames() {
		if cur := state.Networks[n]; cur.Exists && cur.UnitFile != "" {
			names = append(names, n)
		}
	}
	if len(names) == 0 {
		return
	}
	out, _ := r.dockerRun(ctx, append([]string{"network", "inspect", "--format", "{{.Name}}{{range .IPAM.Config}} {{.Subnet}}{{end}}"}, names...)...)
	for _, line := range strings.Split(out, "\n") {
		if f := strings.Fields(line); len(f) > 1 {
			if cur, ok := state.Networks[f[0]]; ok && cur.Exists && cur.UnitFile != "" {
				cur.Subnets = f[1:]
				state.Networks[f[0]] = cur
			}
		}
	}
}

// unitStateOf derives a systemd-like state from the containers: running is active, restarting (the restart
// policy's crash loop) restarting, stopped inactive.
func unitStateOf(containers []containerInfo) (model.UnitState, string) {
	var states []string
	for _, c := range workload(containers) {
		states = append(states, c.state)
	}
	if slices.Contains(states, "running") {
		return model.UnitActive, "running"
	}
	if slices.Contains(states, "restarting") {
		return model.UnitRestarting, "restarting"
	}
	if len(states) == 0 {
		return model.UnitInactive, "dead"
	}
	return model.UnitInactive, strings.Join(slices.Compact(slices.Sorted(slices.Values(states))), ",")
}

type containerInfo struct {
	id    string
	name  string
	image string
	// state is docker's own word for it: running, exited, created, restarting, paused, dead.
	state    string
	exitCode int
	health   string
	restarts int       // read by Health only, docker ps does not tell
	started  time.Time // read by Health only
	infra    bool
}

// exitedStatus matches "Exited (1) 3 minutes ago".
var exitedStatus = regexp.MustCompile(`^Exited \((\d+)\)`)

// healthFromStatus: "Up 2 minutes (healthy)" -> "healthy"; docker says "health: starting".
func healthFromStatus(status string) string {
	switch {
	case strings.Contains(status, "(healthy)"):
		return "healthy"
	case strings.Contains(status, "(unhealthy)"):
		return "unhealthy"
	case strings.Contains(status, "(health: starting)"):
		return "starting"
	}
	return ""
}

// listContainers returns podcd-labelled containers grouped by app, sorted by name; app narrows it to one.
func (r *Runtime) listContainers(ctx context.Context, app string) (map[string][]containerInfo, error) {
	args := []string{"ps", "--all", "--no-trunc", "--filter", "label=" + config.LabelManaged + "=true"}
	if app != "" {
		args = append(args, "--filter", "label="+config.LabelApp+"="+app)
	}
	out, err := r.dockerRun(ctx, append(args, "--format", "{{json .}}")...)
	if err != nil {
		return nil, fmt.Errorf("listing containers: %w", err)
	}
	result := map[string][]containerInfo{}
	for _, line := range strings.Split(out, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var raw struct {
			ID     string `json:"ID"`
			Names  string `json:"Names"`
			Image  string `json:"Image"`
			State  string `json:"State"`
			Status string `json:"Status"`
			Labels string `json:"Labels"`
		}
		if err := json.Unmarshal([]byte(line), &raw); err != nil {
			return nil, fmt.Errorf("parsing docker ps output: %w", err)
		}
		labels := parseLabels(raw.Labels)
		app := labels[config.LabelApp]
		if app == "" {
			continue
		}
		id := raw.ID
		if len(id) > 12 {
			id = id[:12]
		}
		c := containerInfo{id: id, name: raw.Names, image: raw.Image, state: raw.State,
			health: healthFromStatus(raw.Status), infra: labels[labelInfra] == "true"}
		if m := exitedStatus.FindStringSubmatch(raw.Status); m != nil {
			c.exitCode, _ = strconv.Atoi(m[1])
		}
		result[app] = append(result[app], c)
	}
	for app := range result {
		slices.SortFunc(result[app], func(a, b containerInfo) int { return strings.Compare(a.name, b.name) })
	}
	return result, nil
}

// parseLabels reads docker's "k=v,k=v" label column.
func parseLabels(s string) map[string]string {
	out := map[string]string{}
	for _, kv := range strings.Split(s, ",") {
		if k, v, ok := strings.Cut(kv, "="); ok {
			out[k] = v
		}
	}
	return out
}

// workload drops the infra container.
func workload(containers []containerInfo) []containerInfo {
	var out []containerInfo
	for _, c := range containers {
		if !c.infra {
			out = append(out, c)
		}
	}
	return out
}

// Apply writes the record and manifest, builds the Compose project and recreates every container, init containers first.
//
// The project is built, both files staged and images pulled as their pullPolicy says first, so a manifest docker
// cannot run, a full disk or an image that cannot be had fails before anything changes. From the manifest put in
// place on, a failure puts the old record and manifest back, when both were there, and plays the old manifest
// again: the compose file and the files beside it are built from the manifest, so they come back with it. The
// planner wants every application running, so the old version is brought up whether or not it ran before.
func (r *Runtime) Apply(ctx context.Context, app model.Application) (err error) {
	unit, err := r.rend.Render(app)
	if err != nil {
		return err
	}
	// A killed apply leaves its staged files behind, the manifest's and the compose file's with resolved
	// secrets; the reconcile lock keeps any other apply of this application away.
	for _, path := range []string{unit.ManifestPath, unit.Path, r.composePath(app.Name)} {
		_ = atomicfile.Sweep(path)
	}
	cf, data, files, err := r.project(app.Name, app.Manifest)
	if err != nil {
		return err
	}
	newManifest, err := r.stage(unit.ManifestPath, unit.Manifest, 0o600)
	if err != nil {
		return fmt.Errorf("writing manifest for %s: %w", app.Name, err)
	}
	defer newManifest.Discard()
	newUnit, err := r.stage(unit.Path, unit.Content, 0o644)
	if err != nil {
		return fmt.Errorf("writing unit for %s: %w", app.Name, err)
	}
	defer newUnit.Discard()
	// Images are pulled first, missing ones and those with pullPolicy Always: a pull that fails, or a missing
	// pullPolicy Never image, leaves the old version as it was.
	for _, name := range slices.Sorted(maps.Keys(cf.Services)) {
		s := cf.Services[name]
		if s.PullPolicy != "always" {
			if _, err := r.dockerRun(ctx, "image", "inspect", "--format", "{{.Id}}", s.Image); err == nil {
				continue
			}
		}
		if s.PullPolicy == "never" {
			return fmt.Errorf("%s for %s is not on this host and its imagePullPolicy is Never", s.Image, app.Name)
		}
		if _, err := r.dockerRun(ctx, "pull", "--quiet", s.Image); err != nil {
			return fmt.Errorf("pulling %s for %s: %w", s.Image, app.Name, err)
		}
	}

	oldManifest, manifestErr := os.ReadFile(unit.ManifestPath)
	oldUnit, unitErr := os.ReadFile(unit.Path)
	// A manifest that could not be put in place changed nothing.
	if err := r.commit(newManifest); err != nil {
		return fmt.Errorf("writing manifest for %s: %w", app.Name, err)
	}
	// Without the record there is no previous version: a removal, or a first install, was cut short. An empty
	// manifest is none either.
	runnable := manifestErr == nil && unitErr == nil && len(oldManifest) > 0
	if runnable {
		defer func() {
			if err == nil {
				return
			}
			// On a line of its own: the error may end with the logs' tail.
			if restoreErr := r.restore(context.WithoutCancel(ctx), app.Name, unit, oldManifest, oldUnit); restoreErr != nil {
				err = fmt.Errorf("%w\nrestoring the previous version: %w", err, restoreErr)
			} else {
				err = rolledBack{fmt.Errorf("%w\nthe previous version runs again", err)}
			}
		}()
	}
	if err := r.commit(newUnit); err != nil {
		return fmt.Errorf("writing unit for %s: %w", app.Name, err)
	}
	err = r.up(ctx, app.Name, data, files)
	if err != nil && !runnable && (manifestErr == nil || unitErr == nil) {
		// Half a previous version, or an empty one: up replaced whatever containers ran, and nothing on disk can run again.
		err = fmt.Errorf("%w\nrestoring the previous version: no runnable version on disk, so %s is down", err, app.Name)
	}
	return err
}

// rolledBack is an apply's error once the previous version runs again.
type rolledBack struct{ error }

func (e rolledBack) Is(target error) bool { return target == runtime.ErrRolledBack }
func (e rolledBack) Unwrap() error        { return e.error }

// restore puts back the record and manifest an apply replaced, plays the old manifest and requires its
// containers running r.settle later. It plays nothing when a file could not be put back: the pair on disk
// would be neither version.
func (r *Runtime) restore(ctx context.Context, app string, unit renderer.Unit, oldManifest, oldUnit []byte) error {
	if err := r.put(unit.Path, oldUnit, 0o644); err != nil {
		return fmt.Errorf("unit: %w", err)
	}
	if err := r.put(unit.ManifestPath, oldManifest, 0o600); err != nil {
		return fmt.Errorf("manifest: %w", err)
	}
	if err := r.play(ctx, app, oldManifest); err != nil {
		return err
	}
	return r.settled(ctx, app, oldManifest)
}

// settled reads the project's containers until they have stayed running for r.settle and names those that
// have not: a version that exits right after its start shows as running at first. Init containers are done
// once up returns. A listing that fails confirms nothing, so it fails the restore.
func (r *Runtime) settled(ctx context.Context, app string, manifest []byte) error {
	m, err := parseManifest(manifest)
	if err != nil {
		return err
	}
	var initNames []string
	for _, c := range m.pod.Spec.InitContainers {
		initNames = append(initNames, c.Name)
	}
	deadline := time.Now().Add(r.settle)
	for {
		containers, err := r.listContainers(ctx, app)
		if err != nil {
			return err
		}
		var down []string
		running := 0
		for _, c := range workload(containers[app]) {
			switch {
			case model.IsInitContainer(initNames, c.name):
			case c.state == "running":
				running++
			default:
				down = append(down, c.name+" is "+cmp.Or(c.state, "in an unknown state"))
			}
		}
		if len(down) > 0 {
			return fmt.Errorf("%s after its start", strings.Join(down, ", "))
		}
		if running == 0 {
			return errors.New("no container runs after its start")
		}
		if !time.Now().Before(deadline) {
			return nil
		}
		time.Sleep(min(250*time.Millisecond, time.Until(deadline)))
	}
}

// play builds the Compose project from the manifest alone and brings it up.
func (r *Runtime) play(ctx context.Context, app string, manifest []byte) error {
	_, data, files, err := r.project(app, manifest)
	if err != nil {
		return err
	}
	return r.up(ctx, app, data, files)
}

// project translates a manifest into the compose project, its file and the files beside it, touching nothing.
func (r *Runtime) project(app string, manifest []byte) (composeFile, []byte, []file, error) {
	m, err := parseManifest(manifest)
	if err != nil {
		return composeFile{}, nil, nil, fmt.Errorf("%s: %w", app, err)
	}
	cf, files, err := compose(app, m, r.projectDir(app), r.pauseImage)
	if err != nil {
		return composeFile{}, nil, nil, fmt.Errorf("%s: %w", app, err)
	}
	data, err := marshalCompose(cf)
	if err != nil {
		return composeFile{}, nil, nil, fmt.Errorf("%s: rendering compose file: %w", app, err)
	}
	return cf, data, files, nil
}

// up lays out the project's files and recreates its containers.
func (r *Runtime) up(ctx context.Context, app string, data []byte, files []file) error {
	dir := r.projectDir(app)
	// Laid out fresh, so a key removed in Git does not linger as a file.
	for _, sub := range []string{"configmaps", "secrets"} {
		if err := os.RemoveAll(filepath.Join(dir, sub)); err != nil {
			return fmt.Errorf("%s: clearing %s: %w", app, filepath.Join(dir, sub), err)
		}
	}
	// Traversable by container users; the 0700 stateDir above keeps other host users out.
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("%s: creating %s: %w", app, dir, err)
	}
	for _, f := range files {
		if err := writeFile(f); err != nil {
			return fmt.Errorf("%s: writing %s: %w", app, f.path, err)
		}
	}
	// The compose file carries resolved secrets: agent user only.
	if err := r.put(r.composePath(app), data, 0o600); err != nil {
		return fmt.Errorf("%s: writing compose file: %w", app, err)
	}
	if _, err := r.composeRun(ctx, app, "up", "--detach", "--force-recreate", "--remove-orphans", "--quiet-pull"); err != nil {
		return fmt.Errorf("starting %s: %w%s", projectName(app), err, r.diagnose(ctx, app))
	}
	return nil
}

// put writes a file in place through the stage and commit seams.
func (r *Runtime) put(path string, data []byte, mode os.FileMode) error {
	s, err := r.stage(path, data, mode)
	if err != nil {
		return err
	}
	defer s.Discard()
	return r.commit(s)
}

// writeFile writes a key's content, or a mount point docker expects to exist.
func writeFile(f file) error {
	if f.dir {
		return os.MkdirAll(f.path, 0o755)
	}
	if f.data == nil {
		if _, err := os.Stat(f.path); err == nil {
			return nil // a key already written is its own mount point
		}
	}
	return atomicfile.Write(f.path, f.data, f.mode)
}

// Remove takes the project down and deletes its record, manifest and files. Volumes are kept.
func (r *Runtime) Remove(ctx context.Context, app string) error {
	if _, err := os.Stat(r.composePath(app)); err == nil {
		if _, err := r.composeRun(ctx, app, "down", "--remove-orphans"); err != nil {
			return fmt.Errorf("stopping %s: %w", projectName(app), err)
		}
	}
	// Remove leftovers by label so the names are free next time.
	containers, err := r.listContainers(ctx, app)
	if err != nil {
		return err
	}
	if left := containers[app]; len(left) > 0 {
		args := []string{"rm", "--force"}
		for _, c := range left {
			args = append(args, c.id)
		}
		if _, err := r.dockerRun(ctx, args...); err != nil {
			return fmt.Errorf("removing containers of %s: %w", app, err)
		}
	}
	for _, path := range []string{filepath.Join(r.unitDir, renderer.KubeFileName(app)), r.rend.ManifestPath(app)} {
		if err := removeIfExists(path); err != nil {
			return fmt.Errorf("removing %s: %w", path, err)
		}
		_ = atomicfile.Sweep(path) // what a killed apply staged
	}
	if err := os.RemoveAll(r.projectDir(app)); err != nil {
		return fmt.Errorf("removing %s: %w", r.projectDir(app), err)
	}
	return nil
}

// removeIfExists deletes a file; a missing file, or no path at all, is not an error.
func removeIfExists(path string) error {
	if path == "" {
		return nil
	}
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// Restart replays an application from its manifest, rebuilding the project (hand edits are discarded).
func (r *Runtime) Restart(ctx context.Context, app string) error {
	manifest, err := os.ReadFile(r.rend.ManifestPath(app))
	if err != nil {
		return fmt.Errorf("restarting %s: %w", app, err)
	}
	return r.play(ctx, app, manifest)
}

// Health gives the same verdict as the podman runtime.
func (r *Runtime) Health(ctx context.Context, app model.Application) (model.Health, error) {
	h, _, err := r.health(ctx, app)
	return h, err
}

// health is Health, and when the last restart window of its containers ends (zero when none runs).
func (r *Runtime) health(ctx context.Context, app model.Application) (model.Health, time.Time, error) {
	containers, err := r.listContainers(ctx, app.Name)
	if err != nil {
		return model.Health{App: app.Name, CheckedAt: time.Now().UTC()}, time.Time{}, err
	}
	running := workload(containers[app.Name])
	r.readStarts(ctx, running)
	now := time.Now().UTC()
	h := healthForContainers(app.Name, running, app.InitContainers, now)
	if h.OK() {
		return h, time.Time{}, nil
	}
	var settles time.Time
	for _, c := range running {
		if restarting(c, now) && c.started.Add(restartWindow).After(settles) {
			settles = c.started.Add(restartWindow)
		}
	}
	if why := r.explain(ctx, troubled(running, app.InitContainers)); why != "" {
		h.Message += "; " + why
	}
	return h, settles, nil
}

// readStarts fills restarts and started of running containers without a healthcheck from one docker inspect.
// A container gone since docker ps fails the inspect, but docker still prints the others: the output is read
// all the same. A container not in it keeps zero: the verdict is then the one before restarts were read.
func (r *Runtime) readStarts(ctx context.Context, containers []containerInfo) {
	var names []string
	for _, c := range containers {
		if c.state == "running" && c.health == "" {
			names = append(names, c.name)
		}
	}
	if len(names) == 0 {
		return
	}
	out, _ := r.dockerRun(ctx, append([]string{"inspect", "--format", "{{json .}}"}, names...)...)
	for _, line := range strings.Split(out, "\n") {
		var c struct {
			Name         string `json:"Name"`
			RestartCount int    `json:"RestartCount"`
			State        struct {
				StartedAt time.Time `json:"StartedAt"`
			} `json:"State"`
		}
		if json.Unmarshal([]byte(line), &c) != nil {
			continue
		}
		for i := range containers {
			if containers[i].name == strings.TrimPrefix(c.Name, "/") {
				containers[i].restarts, containers[i].started = c.RestartCount, c.State.StartedAt
			}
		}
	}
}

func healthForContainers(app string, containers []containerInfo, initNames []string, checkedAt time.Time) model.Health {
	h := model.Health{App: app, CheckedAt: checkedAt}
	var regular, init []containerInfo
	for _, c := range containers {
		if model.IsInitContainer(initNames, c.name) {
			init = append(init, c)
		} else {
			regular = append(regular, c)
		}
	}
	if len(regular) == 0 {
		h.Status, h.Message = model.HealthUnhealthy, "no containers"
		return h
	}
	var incomplete, failed []string
	for _, c := range init {
		switch c.state {
		case "exited":
			if c.exitCode != 0 {
				failed = append(failed, fmt.Sprintf("%s exited with code %d", c.name, c.exitCode))
			}
		case "running", "created":
			incomplete = append(incomplete, c.name)
		default:
			failed = append(failed, fmt.Sprintf("%s is %s", c.name, cmp.Or(c.state, "in an unknown state")))
		}
	}
	if len(failed) > 0 {
		h.Status, h.Message = model.HealthUnhealthy, "init container failed: "+strings.Join(failed, ", ")
		return h
	}
	if len(incomplete) > 0 {
		h.Status, h.Message = model.HealthUnknown, "init container still running: "+strings.Join(incomplete, ", ")
		return h
	}
	var notRunning, unhealthy, starting []string
	for _, c := range regular {
		if c.state != "running" {
			notRunning = append(notRunning, fmt.Sprintf("%s is %s", c.name, cmp.Or(c.state, "in an unknown state")))
		} else if restarting(c, checkedAt) {
			notRunning = append(notRunning, fmt.Sprintf("%s is restarting (restarted %d time%s)", c.name, c.restarts, plural(c.restarts)))
		}
		switch c.health {
		case "unhealthy":
			unhealthy = append(unhealthy, c.name)
		case "starting":
			starting = append(starting, c.name)
		}
	}
	switch {
	case len(notRunning) > 0:
		h.Status, h.Message = model.HealthUnhealthy, strings.Join(notRunning, ", ")
	case len(unhealthy) > 0:
		h.Status, h.Message = model.HealthUnhealthy, "healthcheck failing: "+strings.Join(unhealthy, ", ")
	case len(starting) > 0:
		h.Status, h.Message = model.HealthUnknown, "healthcheck not passed yet: "+strings.Join(starting, ", ")
	default:
		h.Status, h.Message = model.HealthHealthy, "all application containers running"
	}
	return h
}

// troubled names the containers a bad verdict is about.
func troubled(containers []containerInfo, initNames []string) []string {
	var out []string
	for _, c := range containers {
		if model.IsInitContainer(initNames, c.name) && c.state == "exited" && c.exitCode == 0 {
			continue
		}
		if c.state != "running" || c.health == "unhealthy" || c.health == "starting" || restarting(c, time.Now()) {
			out = append(out, c.name)
		}
	}
	return out
}

// explain returns one short reason per container from a single docker inspect.
func (r *Runtime) explain(ctx context.Context, names []string) string {
	if len(names) == 0 {
		return ""
	}
	out, err := r.dockerRun(ctx, append([]string{"inspect", "--format", "{{json .}}"}, names...)...)
	if err != nil {
		return ""
	}
	var parts []string
	for _, line := range strings.Split(out, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var c struct {
			Name         string `json:"Name"`
			RestartCount int    `json:"RestartCount"`
			State        struct {
				Error     string `json:"Error"`
				OOMKilled bool   `json:"OOMKilled"`
				Health    *struct {
					FailingStreak int `json:"FailingStreak"`
					Log           []struct {
						ExitCode int    `json:"ExitCode"`
						Output   string `json:"Output"`
					} `json:"Log"`
				} `json:"Health"`
			} `json:"State"`
		}
		if err := json.Unmarshal([]byte(line), &c); err != nil {
			continue
		}
		var why []string
		if c.State.OOMKilled {
			why = append(why, "OOM killed")
		}
		if c.State.Error != "" {
			why = append(why, c.State.Error)
		}
		if c.RestartCount > 0 {
			why = append(why, fmt.Sprintf("restarted %d time%s", c.RestartCount, plural(c.RestartCount)))
		}
		if h := c.State.Health; h != nil {
			if h.FailingStreak > 0 {
				why = append(why, fmt.Sprintf("%d consecutive check failure%s", h.FailingStreak, plural(h.FailingStreak)))
			}
			if n := len(h.Log); n > 0 && h.Log[n-1].ExitCode != 0 {
				why = append(why, "last check: "+lastLine(h.Log[n-1].Output))
			}
		}
		if len(why) > 0 {
			parts = append(parts, strings.TrimPrefix(c.Name, "/")+": "+strings.Join(why, ", "))
		}
	}
	return strings.Join(parts, "; ")
}

// lastLine returns the final non-empty line of command output, trimmed.
func lastLine(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		if l := strings.TrimSpace(lines[i]); l != "" {
			return l
		}
	}
	return strings.TrimSpace(s)
}

// restarting: no healthcheck to tell, restarted, and its last start is recent.
func restarting(c containerInfo, now time.Time) bool {
	return c.health == "" && c.restarts > 0 && now.Sub(c.started) < restartWindow
}

func plural(n int) string {
	if n == 1 {
		return ""
	}
	return "s"
}

// WaitHealthy polls Health until healthy or out of retries.
func (r *Runtime) WaitHealthy(ctx context.Context, app model.Application) model.Health {
	select {
	case <-ctx.Done():
	case <-time.After(waitSettle):
	}
	// A container that restarted early in the wait (a dependency not ready yet) gets its restart window, up to
	// one window past the retries; a crash loop's window keeps moving past that limit.
	limit := time.Now().Add(time.Duration(waitRetries)*waitInterval + restartWindow)
	var last model.Health
	for attempt := 0; ; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				last.Message = "gave up waiting: " + ctx.Err().Error()
				last.Status = model.HealthUnknown
				return last
			case <-time.After(waitInterval):
			}
		}
		h, settles, err := r.health(ctx, app)
		if err != nil {
			h = model.Health{App: app.Name, Status: model.HealthUnknown, Message: err.Error(), CheckedAt: time.Now().UTC()}
		}
		last = h
		windowEnds := settles.After(time.Now()) && !settles.After(limit) // a restart window to wait out
		if last.OK() || attempt >= waitRetries && !windowEnds {
			return last
		}
	}
}

// Logs returns the most recent lines every container of the project wrote.
func (r *Runtime) Logs(ctx context.Context, app string, lines int) (string, error) {
	if lines <= 0 {
		lines = 50
	}
	return r.composeRun(ctx, app, "logs", "--no-color", "--timestamps", "--tail", strconv.Itoa(lines))
}

// diagnose adds the tail of the project's logs to an error.
func (r *Runtime) diagnose(ctx context.Context, app string) string {
	logs, err := r.Logs(ctx, app, 15)
	if err != nil || strings.TrimSpace(logs) == "" {
		return ""
	}
	return "\nlast log lines for " + projectName(app) + ":\n" + strings.TrimRight(logs, "\n")
}

// listNetworks maps every docker network to whether it carries podcd's label.
func (r *Runtime) listNetworks(ctx context.Context) (map[string]bool, error) {
	out, err := r.dockerRun(ctx, "network", "ls", "--format", "{{json .}}")
	if err != nil {
		return nil, fmt.Errorf("listing networks: %w", err)
	}
	result := map[string]bool{}
	for _, line := range strings.Split(out, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var raw struct {
			Name   string `json:"Name"`
			Labels string `json:"Labels"`
		}
		if err := json.Unmarshal([]byte(line), &raw); err != nil {
			return nil, fmt.Errorf("parsing docker network ls output: %w", err)
		}
		result[raw.Name] = parseLabels(raw.Labels)[labelNetwork] != ""
	}
	return result, nil
}

// ApplyNetwork writes a network's record and makes docker have it. A recorded
// network is recreated (its containers stopped; the planner restarts their
// apps); an unrecorded one is created, or adopted if docker already has it.
func (r *Runtime) ApplyNetwork(ctx context.Context, net model.Network) (err error) {
	if net.DisableDNS || len(net.DNS) > 0 {
		return fmt.Errorf("network %s: disableDNS and dns are podman options docker does not have", net.Name)
	}
	unit, err := r.rend.RenderNetwork(net)
	if err != nil {
		return err
	}
	old, readErr := os.ReadFile(unit.Path)
	recreate := readErr == nil
	if recreate {
		// A container attached since the pass inspected the host holds a recreate: nothing is written or stopped.
		if err := runtime.RecheckNetwork(ctx, r, net.Name); err != nil {
			return err
		}
	}

	if err := atomicfile.Write(unit.Path, unit.Content, 0o644); err != nil {
		return fmt.Errorf("writing unit for network %s: %w", net.Name, err)
	}
	if recreate {
		// A recreate that fails puts the previous network back, from its record: the change stays planned. One that
		// is not back is reported as lost.
		defer func() {
			if err == nil {
				return
			}
			if rerr := r.restoreNetwork(context.WithoutCancel(ctx), net.Name, unit.Path, old); rerr != nil {
				err = fmt.Errorf("%w; %w: %w", err, runtime.ErrNetworkLost, rerr)
				return
			}
			err = fmt.Errorf("%w. podcd restored the previous network", err)
		}()
	}
	existing, err := r.listNetworks(ctx)
	if err != nil {
		return err
	}
	if _, exists := existing[net.Name]; exists {
		if !recreate {
			return nil
		}
		if err := r.stopOn(ctx, net.Name); err != nil {
			return err
		}
		if _, err := r.dockerRun(ctx, "network", "rm", net.Name); err != nil {
			return fmt.Errorf("removing network %s so it can be recreated: %w", net.Name, err)
		}
	}
	if _, err := r.dockerRun(ctx, createNetworkArgs(net)...); err != nil {
		return fmt.Errorf("creating network %s: %w", net.Name, err)
	}
	return nil
}

// StartNetwork creates the network if docker lost it, and leaves one that exists alone.
func (r *Runtime) StartNetwork(ctx context.Context, net model.Network) error {
	existing, err := r.listNetworks(ctx)
	if err != nil {
		return err
	}
	if _, exists := existing[net.Name]; exists {
		return nil
	}
	if _, err := r.dockerRun(ctx, createNetworkArgs(net)...); err != nil {
		return fmt.Errorf("creating network %s: %w", net.Name, err)
	}
	return nil
}

// restoreNetwork writes the record a failed recreate replaced and, if the network is gone, creates it again as the
// record describes it. It is back only when docker lists it.
func (r *Runtime) restoreNetwork(ctx context.Context, name, path string, old []byte) error {
	if err := atomicfile.Write(path, old, 0o644); err != nil {
		return fmt.Errorf("restoring the old record: %w", err)
	}
	existing, err := r.listNetworks(ctx)
	if err != nil {
		return err
	}
	if _, exists := existing[name]; !exists {
		if _, err := r.dockerRun(ctx, createNetworkArgs(recordedNetwork(name, old))...); err != nil {
			return fmt.Errorf("creating network %s from the old record: %w", name, err)
		}
	}
	if existing, err = r.listNetworks(ctx); err == nil {
		if _, exists := existing[name]; !exists {
			err = fmt.Errorf("docker lists no network %s after creating it", name)
		}
	}
	return err
}

// recordedNetwork reads back the settings a network record was rendered from.
func recordedNetwork(name string, record []byte) model.Network {
	net := model.Network{Name: name}
	for _, line := range strings.Split(string(record), "\n") {
		key, value, _ := strings.Cut(strings.TrimSpace(line), "=")
		value = renderer.Unquote(value)
		switch key {
		case "Driver":
			net.Driver = value
		case "Subnet":
			net.Subnet = value
		case "Gateway":
			net.Gateway = value
		case "IPRange":
			net.IPRange = value
		case "Internal":
			net.Internal = value == "true"
		case "IPv6":
			net.IPv6 = value == "true"
		case "Options":
			if k, v, ok := strings.Cut(value, "="); ok {
				if net.Options == nil {
					net.Options = map[string]string{}
				}
				net.Options[k] = v
			}
		}
	}
	return net
}

func createNetworkArgs(net model.Network) []string {
	args := []string{"network", "create",
		"--label", config.LabelManaged + "=true", "--label", labelNetwork + "=" + net.Name}
	if net.Driver != "" {
		args = append(args, "--driver", net.Driver)
	}
	if net.Subnet != "" {
		args = append(args, "--subnet", net.Subnet)
	}
	if net.Gateway != "" {
		args = append(args, "--gateway", net.Gateway)
	}
	if net.IPRange != "" {
		args = append(args, "--ip-range", net.IPRange)
	}
	if net.Internal {
		args = append(args, "--internal")
	}
	if net.IPv6 {
		args = append(args, "--ipv6")
	}
	for _, k := range slices.Sorted(maps.Keys(net.Options)) {
		args = append(args, "--opt", k+"="+net.Options[k])
	}
	return append(args, net.Name)
}

// RemoveNetwork removes a network if podcd created it (an adopted one is left alone), stopping podcd's containers
// on it, never forcing, and deletes its record. The record stays until the network is gone: a removal that fails is
// tried again.
func (r *Runtime) RemoveNetwork(ctx context.Context, network string) error {
	if err := runtime.RecheckNetwork(ctx, r, network); err != nil {
		return err
	}
	existing, err := r.listNetworks(ctx)
	if err != nil {
		return err
	}
	if existing[network] {
		if err := r.stopOn(ctx, network); err != nil {
			return err
		}
		if _, err := r.dockerRun(ctx, "network", "rm", network); err != nil && !networkMissing(err) {
			return fmt.Errorf("removing network %s: %w", network, err)
		}
	}
	if err := removeIfExists(filepath.Join(r.unitDir, renderer.NetworkFileName(network))); err != nil {
		return fmt.Errorf("removing unit for network %s: %w", network, err)
	}
	return nil
}

// stopOn stops podcd's containers on a network, as podman's Requires= stops its pods. A foreign
// container still on it makes the network rm fail instead.
func (r *Runtime) stopOn(ctx context.Context, network string) error {
	out, err := r.dockerRun(ctx, "ps", "--quiet", "--filter", "network="+network, "--filter", "label="+config.LabelManaged+"=true")
	if err != nil {
		return fmt.Errorf("listing containers on network %s: %w", network, err)
	}
	if ids := strings.Fields(out); len(ids) > 0 {
		if _, err := r.dockerRun(ctx, append([]string{"stop"}, ids...)...); err != nil {
			return fmt.Errorf("stopping containers on network %s: %w", network, err)
		}
	}
	return nil
}

// networkMissing reports docker's error for a network that does not exist.
func networkMissing(err error) bool {
	return strings.Contains(err.Error(), "No such network") || strings.Contains(err.Error(), "network not found")
}

// composeRun runs a compose command against one application's project.
func (r *Runtime) composeRun(ctx context.Context, app string, args ...string) (string, error) {
	base := []string{"compose", "--project-name", projectName(app)}
	if _, err := os.Stat(r.composePath(app)); err == nil {
		base = append(base, "--file", r.composePath(app))
	}
	return r.dockerRun(ctx, append(base, args...)...)
}

// PruneImages removes every image no container uses, daemon-wide.
func (r *Runtime) PruneImages(ctx context.Context) (int, error) {
	out, err := r.dockerRun(ctx, "image", "prune", "--all", "--force")
	if err != nil {
		return 0, fmt.Errorf("pruning images: %w", err)
	}
	return strings.Count(out, "deleted: "), nil
}

// Login runs docker login; the daemon's pulls read ~/.docker/config.json.
func (r *Runtime) Login(ctx context.Context, server, username, password string) error {
	_, err := r.exec(ctx, subprocess.Command{
		Bin: r.docker, Args: []string{"login", "--username=" + username, "--password-stdin", "--", server},
		Env: append(os.Environ(), "LC_ALL=C"), Stdin: password, Timeout: r.timeout,
	})
	if err != nil {
		return fmt.Errorf("registry login to %s: %w", server, err)
	}
	return nil
}

func (r *Runtime) dockerRun(ctx context.Context, args ...string) (string, error) {
	return r.exec(ctx, subprocess.Command{Bin: r.docker, Args: args, Env: append(os.Environ(), "LC_ALL=C"), Timeout: r.timeout})
}
