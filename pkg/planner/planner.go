// Package planner turns (desired, actual) into an explicit list of changes.
package planner

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
	sigyaml "sigs.k8s.io/yaml"

	"github.com/podcd/podcd/pkg/model"
	"github.com/podcd/podcd/pkg/renderer"
)

// Options tunes planning decisions that are policy rather than fact.
type Options struct {
	// Prune removes managed applications Git no longer declares; otherwise they are reported as no-ops.
	Prune bool
	// Protected applications failed to compile transiently (e.g. ExternalSecret); never pruned.
	Protected map[string]bool
	// Degraded applications keep the version on disk: no update to Git's version, but a restart of the one on disk.
	// The value says why, for the plan.
	Degraded map[string]string
	// Held networks are left as they are: a change Git asks for would stop or remove what podcd may not touch. The value
	// says why, for the plan.
	Held map[string]string
}

// Build computes the plan that would make actual match desired.
func Build(desired model.DesiredState, actual model.ActualState, rend *renderer.Renderer, opts Options) (model.Plan, error) {
	var plan model.Plan
	seen := map[string]bool{}

	// Networks first: recreating one takes its pods down, so they get restarted below.
	recreated, err := planNetworks(desired, actual, rend, opts, &plan)
	if err != nil {
		return model.Plan{}, err
	}

	apps := slices.Clone(desired.Applications)
	slices.SortFunc(apps, func(a, b model.Application) int { return cmp.Compare(a.Name, b.Name) })

	for i := range apps {
		app := &apps[i]
		seen[app.Name] = true
		degraded := opts.Degraded[app.Name]
		act := func(t model.ActionType, reason string, details ...string) {
			plan.Actions = append(plan.Actions, model.Action{Type: t, App: app.Name, Reason: reason, Details: details, Application: app, Degraded: degraded})
		}

		unit, err := rend.Render(*app)
		if err != nil {
			return model.Plan{}, fmt.Errorf("rendering %s: %w", app.Name, err)
		}

		cur, exists := actual.Apps[app.Name]
		stale := cur.UnitFileHash != model.HashBytes(unit.Content)
		running := *app // the version whose containers and networks run: Git's, or the one on disk when degraded
		// Nothing of the app on the host, or its unit or manifest gone: no version on disk to restart, Git's is applied.
		if !stale || !exists || cur.UnitFile == "" || len(cur.ManifestContent) == 0 {
			degraded = ""
		}
		if degraded != "" {
			running = model.Application{InitContainers: OnDiskInitContainers(cur.ManifestContent), ManagedNetworks: onDiskNetworks(cur.UnitContent)}
		}
		switch {
		case !exists:
			act(model.ActionCreate, "not present on this host", imageDetails(*app)...)
		case !cur.Managed:
			// Somebody else owns this unit, guessing would be how you delete someone's database.
			return model.Plan{}, fmt.Errorf("application %q: unit %s exists but is not managed by podcd; "+
				"remove it by hand or restore its podcd header before reconciling", app.Name, cur.UnitFile)
		case stale && degraded == "":
			// The version on disk first, on its recreated network: a failed update puts back a running version. An
			// update cut short is not: the apply puts the marker's version back first.
			if nets := changedNetworks(model.Application{ManagedNetworks: onDiskNetworks(cur.UnitContent)}, recreated); len(nets) > 0 &&
				(cur.UnitState == model.UnitActive || cur.UnitState == model.UnitRestarting) && len(cur.ManifestContent) > 0 &&
				!strings.HasPrefix(cur.UnitFileHash, model.InterruptedUpdate) {
				act(model.ActionRestart, "network "+strings.Join(nets, ", ")+" is recreated")
			}
			act(model.ActionUpdate, updateReason(cur, unit), changeDetails(cur, unit)...)
		case len(changedNetworks(running, recreated)) > 0:
			act(model.ActionRestart, "network "+strings.Join(changedNetworks(running, recreated), ", ")+" is recreated")
		case cur.UnitState == model.UnitRestarting:
			// Report only: systemd restarts it already; a restart from here would reset its count and nothing more.
			act(model.ActionNoOp, model.CrashLooping(cur.UnitRestarts)+", should be running")
		case cur.UnitState == model.UnitActivating:
			act(model.ActionNoOp, "unit is starting")
		case cur.UnitState != model.UnitActive:
			act(model.ActionRestart, fmt.Sprintf("unit is %s, should be running", cmp.Or(cur.UnitState, model.UnitUnknown)))
		case len(deadContainers(cur, running)) > 0:
			// systemd only watches the service container; a dead workload container leaves the unit active.
			act(model.ActionRestart, "container "+strings.Join(deadContainers(cur, running), ", ")+", should be running")
		case stale:
			act(model.ActionNoOp, "degraded")
		default:
			act(model.ActionNoOp, "up to date")
		}
	}

	for _, name := range actual.Names() {
		cur := actual.Apps[name]
		if !seen[name] && cur.Unverified() {
			plan.Actions = append(plan.Actions, model.Action{Type: model.ActionNoOp, App: name, Reason: cur.WhyNotVerified() + "; podcd never prunes it"})
			continue
		}
		if seen[name] || opts.Protected[name] || !cur.Managed || cur.Conflict != "" {
			continue // ours and still wanted, or not ours at all
		}
		if !opts.Prune && strings.HasPrefix(cur.UnitFileHash, model.InterruptedUpdate) {
			plan.Actions = append(plan.Actions, model.Action{Type: model.ActionRestart, App: name, Reason: "not in Git, pruning disabled (extraneous); an update was cut short, so podcd restores its previous version"})
			continue
		}
		if !opts.Prune {
			plan.Actions = append(plan.Actions, model.Action{Type: model.ActionNoOp, App: name, Reason: "not in Git, pruning disabled (extraneous)"})
			continue
		}
		plan.Actions = append(plan.Actions, model.Action{
			Type:        model.ActionDelete,
			App:         name,
			Reason:      "no longer declared in Git",
			Details:     []string{"stops and removes " + renderer.ServiceName(name)},
			Destructive: true,
		})
	}

	// A network an update moves an application off goes after that update: the old version runs on it until then.
	updated := map[string]bool{}
	for _, a := range plan.Actions {
		if a.Kind == model.KindApplication && a.Type == model.ActionUpdate {
			updated[a.App] = true
		}
	}
	order := func(a model.Action) int {
		if a.Kind == model.KindNetwork && a.Type == model.ActionDelete && UsedBy(a.App, actual, updated) {
			return 6
		}
		return rank(a)
	}
	slices.SortStableFunc(plan.Actions, func(a, b model.Action) int {
		return cmp.Or(cmp.Compare(order(a), order(b)), cmp.Compare(a.App, b.App))
	})
	return plan, nil
}

// planNetworks adds network actions and returns those (re)created, whose pods need a restart.
func planNetworks(desired model.DesiredState, actual model.ActualState, rend *renderer.Renderer, opts Options, plan *model.Plan) (map[string]bool, error) {
	seen := map[string]bool{}
	recreated := map[string]bool{}

	nets := slices.Clone(desired.Networks)
	slices.SortFunc(nets, func(a, b model.Network) int { return cmp.Compare(a.Name, b.Name) })
	for i := range nets {
		net := &nets[i]
		seen[net.Name] = true
		act := func(t model.ActionType, reason string, details ...string) {
			plan.Actions = append(plan.Actions, model.Action{Type: t, Kind: model.KindNetwork, App: net.Name, Reason: reason, Details: details, Network: net})
		}

		unit, err := rend.RenderNetwork(*net)
		if err != nil {
			return nil, fmt.Errorf("rendering network %s: %w", net.Name, err)
		}

		cur, exists := actual.Networks[net.Name]
		switch {
		case !exists:
			// An existing hand-made network of this name is adopted by the runtime.
			act(model.ActionCreate, "not present on this host")
		case !cur.Managed:
			return nil, fmt.Errorf("network %q: unit %s exists but is not managed by podcd; "+
				"remove it by hand or restore its podcd header before reconciling", net.Name, cur.UnitFile)
		case cur.UnitFileHash != model.HashBytes(unit.Content):
			recreated[net.Name] = true
			act(model.ActionUpdate, "configuration in Git changed; podcd recreates the network and restarts every application on it",
				unitDiff(contentLines(string(cur.UnitContent)), contentLines(string(unit.Content)))...)
		case SubnetDiffers(cur, *net):
			// A recreate that failed after its unit was written: the unit matches Git, the network does not.
			recreated[net.Name] = true
			act(model.ActionUpdate, fmt.Sprintf("the network has subnet %s but Git says %s; podcd recreates it and restarts every application on it",
				strings.Join(cur.Subnets, ", "), net.Subnet))
		case !cur.Exists, cur.UnitState != model.UnitActive:
			act(model.ActionRestart, "network should exist")
		default:
			act(model.ActionNoOp, "up to date")
		}
	}

	for _, name := range slices.Sorted(maps.Keys(opts.Held)) {
		plan.Actions = append(plan.Actions, model.Action{Type: model.ActionNoOp, Kind: model.KindNetwork, App: name, Reason: "held: " + opts.Held[name]})
	}
	// Managed networks no longer needed, unless a protected or degraded application's unit on disk still uses one.
	for _, name := range actual.NetworkNames() {
		cur := actual.Networks[name]
		if seen[name] || opts.Held[name] != "" || !cur.Managed || cur.Conflict != "" {
			continue
		}
		if apps := append(Users(name, actual, opts.Protected), Users(name, actual, opts.Degraded)...); len(apps) > 0 {
			slices.Sort(apps)
			plan.Actions = append(plan.Actions, model.Action{Type: model.ActionNoOp, Kind: model.KindNetwork, App: name,
				Reason: StillUsed(slices.Compact(apps))})
			continue
		}
		if !opts.Prune {
			plan.Actions = append(plan.Actions, model.Action{Type: model.ActionNoOp, Kind: model.KindNetwork, App: name, Reason: "no longer needed by anything in Git, but pruning is disabled"})
			continue
		}
		plan.Actions = append(plan.Actions, model.Action{
			Type:        model.ActionDelete,
			Kind:        model.KindNetwork,
			App:         name,
			Reason:      "no longer needed by anything in Git",
			Details:     []string{"removes " + renderer.NetworkServiceName(name) + " and the podman network"},
			Destructive: true,
		})
	}
	return recreated, nil
}

// OnDiskInitContainers names the init containers of a pod manifest on disk.
func OnDiskInitContainers(manifest []byte) []string {
	var names []string
	dec := yaml.NewDecoder(bytes.NewReader(manifest))
	for {
		var doc struct {
			Spec struct {
				InitContainers []struct{ Name string } `yaml:"initContainers"`
			}
		}
		if dec.Decode(&doc) != nil {
			return names
		}
		for _, c := range doc.Spec.InitContainers {
			names = append(names, c.Name)
		}
	}
}

// onDiskNetworks names the managed networks a unit on disk joins.
func onDiskNetworks(unit []byte) []string {
	var names []string
	for _, line := range strings.Split(string(unit), "\n") {
		if file, ok := strings.CutPrefix(strings.TrimSpace(line), "Network="); ok {
			if name, ok := renderer.NetworkFromFileName(file); ok {
				names = append(names, name)
			}
		}
	}
	return names
}

// SubnetDiffers reports whether a network the runtime has lacks the subnet Git gives it. Subnets compare as prefixes:
// the runtime reports 10.89.1.0/24 for 10.89.1.5/24.
func SubnetDiffers(cur model.ActualNetwork, net model.Network) bool {
	if net.Subnet == "" || !cur.Exists || len(cur.Subnets) == 0 {
		return false
	}
	return !slices.ContainsFunc(cur.Subnets, func(s string) bool { return samePrefix(s, net.Subnet) })
}

func samePrefix(a, b string) bool {
	pa, errA := netip.ParsePrefix(a)
	pb, errB := netip.ParsePrefix(b)
	if errA != nil || errB != nil {
		return a == b
	}
	return pa.Masked() == pb.Masked()
}

// OnDiskSubnet is the subnet a network unit on disk sets, or "".
func OnDiskSubnet(unit []byte) string {
	for _, line := range strings.Split(string(unit), "\n") {
		if subnet, ok := strings.CutPrefix(strings.TrimSpace(line), "Subnet="); ok {
			return subnet
		}
	}
	return ""
}

// UsedBy reports whether the on-disk unit of one of these applications, or the one an interrupted update of it
// puts back, names this network. An application without a unit names none: Inspect lists its containers on a
// network as attached.
func UsedBy[V any](network string, actual model.ActualState, apps map[string]V) bool {
	return len(Users(network, actual, apps)) > 0
}

// Users names those of these applications that use the network, as UsedBy reads it, sorted.
func Users[V any](network string, actual model.ActualState, apps map[string]V) []string {
	ref := "Network=" + renderer.NetworkFileName(network)
	var out []string
	for _, app := range slices.Sorted(maps.Keys(apps)) {
		cur := actual.Apps[app]
		if slices.ContainsFunc(strings.Split(string(cur.UnitContent)+"\n"+string(cur.PreviousUnit), "\n"), func(line string) bool { return strings.TrimSpace(line) == ref }) {
			out = append(out, app)
		}
	}
	return out
}

// StillUsed is why podcd keeps a network Git dropped: these applications run on it.
func StillUsed(apps []string) string {
	return "kept: no longer needed by anything in Git, but application " + strings.Join(apps, ", ") + " on this host still uses it"
}

// changedNetworks lists an application's networks this plan recreates, sorted.
func changedNetworks(app model.Application, recreated map[string]bool) []string {
	var out []string
	for _, n := range app.ManagedNetworks {
		if recreated[n] {
			out = append(out, n)
		}
	}
	slices.Sort(out)
	return out
}

// rank orders removals before creations (freeing host ports), with networks
// between the applications leaving them and those joining them. Restarts come
// first of the rest: a version on disk holds no port Git gives another.
func rank(a model.Action) int {
	if a.Kind == model.KindNetwork {
		switch a.Type {
		case model.ActionDelete:
			return 1
		case model.ActionUpdate, model.ActionCreate, model.ActionRestart:
			return 2
		default:
			return 9
		}
	}
	switch a.Type {
	case model.ActionDelete:
		return 0
	case model.ActionRestart:
		return 3
	case model.ActionUpdate:
		return 4
	case model.ActionCreate:
		return 5
	default:
		return 9
	}
}

func imageDetails(app model.Application) []string {
	images := app.ImageList()
	out := make([]string, 0, len(images))
	for _, img := range images {
		out = append(out, "image "+img)
	}
	return append([]string{"pod with " + strconv.Itoa(len(images)) + " container(s), played by podman"}, out...)
}

// deadContainers lists non-running workload containers, init containers excluded.
func deadContainers(cur model.ActualApp, app model.Application) []string {
	var out []string
	for _, c := range cur.Containers {
		if c.State == "running" || model.IsInitContainer(app.InitContainers, c.Name) {
			continue
		}
		out = append(out, fmt.Sprintf("%s is %s", c.Name, cmp.Or(c.State, "in an unknown state")))
	}
	return out
}

func updateReason(cur model.ActualApp, unit renderer.Unit) string {
	switch {
	case strings.HasPrefix(cur.UnitFileHash, model.InterruptedUpdate):
		return "an update was cut short; podcd restores the previous version first"
	case cur.SpecHash != unit.SpecHash && onlySecretsChanged(cur, unit):
		return "a secret's value changed (in Git or in its store)"
	case cur.SpecHash != unit.SpecHash:
		return "configuration in Git changed"
	case strings.HasPrefix(cur.UnitFileHash, "manifest-drift:") && len(cur.ManifestContent) == 0:
		return "manifest is missing or empty"
	case strings.HasPrefix(cur.UnitFileHash, "manifest-drift:"):
		return "manifest changed on disk"
	}
	return "unit file differs from the rendered unit (edited by hand, or written by an older podcd)"
}

// onlySecretsChanged reports whether the unit and the manifest differ in Secret documents alone:
// the spec hash covers resolved secrets, so a rotated value moves it without any change in Git.
func onlySecretsChanged(cur model.ActualApp, unit renderer.Unit) bool {
	if len(cur.ManifestContent) == 0 || !slices.Equal(contentLines(string(cur.UnitContent)), contentLines(string(unit.Content))) {
		return false
	}
	oldSecrets, oldRest := splitSecretLines(manifestLines(cur.ManifestContent))
	newSecrets, newRest := splitSecretLines(manifestLines(unit.Manifest))
	// Same Secrets by name: an added or removed one is a change in Git.
	return slices.Equal(oldRest, newRest) && !slices.Equal(oldSecrets, newSecrets) &&
		slices.Equal(secretNames(oldSecrets), secretNames(newSecrets))
}

func secretNames(lines []string) []string {
	var names []string
	for _, l := range lines {
		name, _, _ := strings.Cut(l, ": (values redacted; hash ")
		names = append(names, name)
	}
	return names
}

func splitSecretLines(lines []string) (secrets, rest []string) {
	for _, l := range lines {
		if strings.HasPrefix(l, "Secret ") && strings.Contains(l, ": (values redacted; hash ") {
			secrets = append(secrets, l)
		} else {
			rest = append(rest, l)
		}
	}
	return secrets, rest
}

// changeDetails lists the unit and manifest lines an update changes.
func changeDetails(cur model.ActualApp, unit renderer.Unit) []string {
	details := unitDiff(contentLines(string(cur.UnitContent)), contentLines(string(unit.Content)))
	return append(details, unitDiff(manifestLines(cur.ManifestContent), manifestLines(unit.Manifest))...)
}

// manifestLines prepares a manifest for diffing, replacing Secret documents with a placeholder.
func manifestLines(manifest []byte) []string {
	if len(manifest) == 0 {
		return nil
	}
	var out []string
	for _, doc := range strings.Split(string(manifest), "\n---\n") {
		if strings.Contains(doc, "\nkind: Secret\n") || strings.HasPrefix(doc, "kind: Secret\n") {
			// Parsed, not scanned: a data key called "name" sorts before metadata and holds a value.
			var meta struct {
				Metadata struct{ Name string } `json:"metadata"`
			}
			name := "?"
			if sigyaml.Unmarshal([]byte(doc), &meta) == nil && meta.Metadata.Name != "" {
				name = meta.Metadata.Name
			}
			out = append(out, "Secret "+name+": (values redacted; hash "+model.HashBytes([]byte(doc))[:12]+")")
			continue
		}
		out = append(out, contentLines(doc)...)
	}
	return out
}

// unitDiff reports the lines that would change.
func unitDiff(oldLines, newLines []string) []string {
	if len(oldLines) == 0 {
		return nil
	}

	inOld := map[string]int{}
	for _, l := range oldLines {
		inOld[l]++
	}
	inNew := map[string]int{}
	for _, l := range newLines {
		inNew[l]++
	}

	var details []string
	for _, l := range oldLines {
		if inNew[l] == 0 {
			details = append(details, "- "+l)
			inNew[l] = -1 // report each distinct line once
		}
	}
	for _, l := range newLines {
		if inOld[l] == 0 {
			details = append(details, "+ "+l)
			inOld[l] = -1
		}
	}
	const maxDetails = 20
	if len(details) > maxDetails {
		extra := len(details) - maxDetails
		details = append(details[:maxDetails], fmt.Sprintf("... and %d more line(s)", extra))
	}
	return details
}

// contentLines drops blank lines, podcd's markers and the spec-hash label (noise in a diff).
func contentLines(s string) []string {
	var out []string
	for _, l := range strings.Split(s, "\n") {
		l = strings.TrimRight(l, "\r")
		if strings.TrimSpace(l) == "" || strings.HasPrefix(l, "#") {
			continue
		}
		if strings.HasPrefix(l, "Label=io.podcd.spec-hash=") {
			continue
		}
		out = append(out, l)
	}
	return out
}
