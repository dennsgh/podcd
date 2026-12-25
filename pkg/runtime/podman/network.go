package podman

// Networks are Quadlet .network units; podcd calls podman directly only to
// recreate (Quadlet's --ignore keeps an existing one) and remove them.

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/podcd/podcd/internal/atomicfile"
	"github.com/podcd/podcd/pkg/config"
	"github.com/podcd/podcd/pkg/model"
	"github.com/podcd/podcd/pkg/renderer"
	"github.com/podcd/podcd/pkg/runtime"
)

// labelNetwork marks the networks podcd created: the ones it removes with their unit. An adopted one is left.
const labelNetwork = "io.podcd.network"

// inspectNetworks fills state.Networks from the units on disk, and what podman has of them. A network without a unit
// here is not this config's, whatever its labels say: labels name no podcd instance.
func (r *Runtime) inspectNetworks(ctx context.Context, state *model.ActualState) error {
	state.Networks = map[string]model.ActualNetwork{}

	entries, err := os.ReadDir(r.unitDir)
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("reading unit directory %s: %w", r.unitDir, err)
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name, ok := renderer.NetworkFromFileName(e.Name())
		if !ok {
			continue
		}
		path := filepath.Join(r.unitDir, e.Name())
		content, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("reading %s: %w", path, err)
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
			UnitName:     renderer.NetworkServiceName(name),
			UnitState:    model.UnitUnknown,
		}
	}

	existing, subnets, err := r.listNetworks(ctx)
	if err != nil {
		return err
	}
	for name := range existing {
		if cur, ok := state.Networks[name]; ok {
			cur.Exists, cur.Subnets = true, subnets[name]
			state.Networks[name] = cur
		}
	}
	if err := r.readAttached(ctx, state); err != nil {
		return err
	}
	return r.fillNetworkUnitStates(ctx, state)
}

// readAttached records, per network, the containers no application this config manages owns. A pod's infra container
// holds the pod's networks and carries no label: its pod is named after the application (--pod fills PodName).
func (r *Runtime) readAttached(ctx context.Context, state *model.ActualState) error {
	out, err := r.podmanRun(ctx, "ps", "--all", "--pod", "--format", "json")
	if err != nil {
		return fmt.Errorf("listing the containers on each network: %w", err)
	}
	var raw []struct {
		ID       string            `json:"Id"`
		Names    []string          `json:"Names"`
		Networks []string          `json:"Networks"`
		PodName  string            `json:"PodName"`
		Labels   map[string]string `json:"Labels"`
	}
	if trimmed := strings.TrimSpace(out); trimmed != "" && trimmed != "null" {
		if err := json.Unmarshal([]byte(trimmed), &raw); err != nil {
			return fmt.Errorf("parsing podman ps output: %w", err)
		}
	}
	for _, c := range raw {
		if state.Apps[cmp.Or(c.Labels[config.LabelApp], c.PodName)].Managed {
			continue
		}
		name := c.ID // one podman lists without a name is on the network all the same
		if len(c.Names) > 0 {
			name = c.Names[0]
		}
		for _, n := range c.Networks {
			if net, ok := state.Networks[n]; ok {
				net.Attached = append(net.Attached, name)
				slices.Sort(net.Attached)
				state.Networks[n] = net
			}
		}
	}
	return nil
}

// listNetworks maps every podman network to whether it carries podcd's label, and to its subnets.
func (r *Runtime) listNetworks(ctx context.Context) (map[string]bool, map[string][]string, error) {
	out, err := r.podmanRun(ctx, "network", "ls", "--format", "json")
	if err != nil {
		return nil, nil, fmt.Errorf("listing networks: %w", err)
	}
	var raw []struct {
		Name    string            `json:"name"`
		Labels  map[string]string `json:"labels"`
		Subnets []struct {
			Subnet string `json:"subnet"`
		} `json:"subnets"`
	}
	trimmed := strings.TrimSpace(out)
	if trimmed == "" || trimmed == "null" {
		return map[string]bool{}, nil, nil
	}
	if err := json.Unmarshal([]byte(trimmed), &raw); err != nil {
		return nil, nil, fmt.Errorf("parsing podman network ls output: %w", err)
	}
	result, subnets := make(map[string]bool, len(raw)), make(map[string][]string, len(raw))
	for _, n := range raw {
		result[n.Name] = n.Labels[labelNetwork] != ""
		for _, s := range n.Subnets {
			subnets[n.Name] = append(subnets[n.Name], s.Subnet)
		}
	}
	return result, subnets, nil
}

// fillNetworkUnitStates asks systemd about every network unit in one call.
func (r *Runtime) fillNetworkUnitStates(ctx context.Context, state *model.ActualState) error {
	names := state.NetworkNames()
	if len(names) == 0 {
		return nil
	}
	args := []string{"show", "--property=Id", "--property=ActiveState", "--property=LoadState"}
	for _, n := range names {
		args = append(args, renderer.NetworkServiceName(n))
	}
	out, err := r.systemctlRun(ctx, args...)
	if err != nil {
		return fmt.Errorf("querying systemd: %w", err)
	}
	byUnit := parseShowBlocks(out)
	for _, n := range names {
		net := state.Networks[n]
		net.UnitState = unitStateOf(byUnit[renderer.NetworkServiceName(n)])
		state.Networks[n] = net
	}
	return nil
}

// ApplyNetwork writes a network's unit and starts it. An existing unit means
// a change: stop the service (and its pods), remove the network, start again.
// Without a unit, an existing podman network is adopted as is. A container
// attached since the pass inspected the host holds a recreate: nothing is
// written or stopped, and the error is a *runtime.NetworkHeldError.
func (r *Runtime) ApplyNetwork(ctx context.Context, net model.Network) (err error) {
	unit, err := r.rend.RenderNetwork(net)
	if err != nil {
		return err
	}
	old, readErr := os.ReadFile(unit.Path)
	recreate := readErr == nil
	if recreate {
		if err := runtime.RecheckNetwork(ctx, r, net.Name); err != nil {
			return err
		}
	}

	if err := atomicfile.Write(unit.Path, unit.Content, 0o644); err != nil {
		return fmt.Errorf("writing unit for network %s: %w", net.Name, err)
	}
	if recreate {
		// A recreate that fails puts the previous network back, from its unit: the change stays planned, and a pod
		// that starts again gets the network it had. One that is not back is reported as lost.
		defer func() {
			if err == nil {
				return
			}
			if rerr := r.restoreNetwork(context.WithoutCancel(ctx), net.Name, unit, old); rerr != nil {
				err = fmt.Errorf("%w; %w: %w", err, runtime.ErrNetworkLost, rerr)
				return
			}
			err = fmt.Errorf("%w. podcd restored the previous network", err)
		}()
	}
	if err := r.daemonReload(ctx); err != nil {
		return err
	}
	if recreate {
		if _, err := r.systemctlRun(ctx, "stop", unit.ServiceName); err != nil && !unitUnknown(err) {
			return fmt.Errorf("stopping %s: %w", unit.ServiceName, err)
		}
		if _, err := r.podmanRun(ctx, "network", "rm", net.Name); err != nil && !networkMissing(err) {
			return fmt.Errorf("removing network %s so it can be recreated: %w", net.Name, err)
		}
	}
	if _, err := r.systemctlRun(ctx, "start", unit.ServiceName); err != nil {
		return fmt.Errorf("starting %s: %w", unit.ServiceName, err)
	}
	return nil
}

// StartNetwork starts the network's service: Quadlet creates a network that is missing and keeps one that exists. The
// service stays active after its network is gone, and starting it then does nothing: it is stopped first.
func (r *Runtime) StartNetwork(ctx context.Context, net model.Network) error {
	existing, _, err := r.listNetworks(ctx)
	if err != nil {
		return err
	}
	if err := r.daemonReload(ctx); err != nil {
		return err
	}
	service := renderer.NetworkServiceName(net.Name)
	if _, exists := existing[net.Name]; !exists {
		if _, err := r.systemctlRun(ctx, "stop", service); err != nil && !unitUnknown(err) {
			return fmt.Errorf("stopping %s: %w", service, err)
		}
	}
	if _, err := r.systemctlRun(ctx, "start", service); err != nil {
		return fmt.Errorf("starting %s: %w", service, err)
	}
	return nil
}

// restoreNetwork writes the unit a failed recreate replaced and starts it: the network is created as it was, or kept
// if it was never removed. It is back only when podman lists it.
func (r *Runtime) restoreNetwork(ctx context.Context, name string, unit renderer.NetworkUnit, old []byte) error {
	if err := atomicfile.Write(unit.Path, old, 0o644); err != nil {
		return fmt.Errorf("restoring the old unit: %w", err)
	}
	if err := r.daemonReload(ctx); err != nil {
		return err
	}
	if _, err := r.systemctlRun(ctx, "start", unit.ServiceName); err != nil {
		return fmt.Errorf("starting %s from the old unit: %w", unit.ServiceName, err)
	}
	existing, _, err := r.listNetworks(ctx)
	if err == nil && !existing[name] {
		err = fmt.Errorf("podman lists no network %s after %s started", name, unit.ServiceName)
	}
	return err
}

// RemoveNetwork stops the unit, removes the network if podcd created it (an adopted one is left alone), never
// forcing, and deletes the unit. The unit stays until the network is gone: a removal that fails is tried again. A
// container attached since the pass inspected the host holds it, as in ApplyNetwork.
func (r *Runtime) RemoveNetwork(ctx context.Context, network string) error {
	if err := runtime.RecheckNetwork(ctx, r, network); err != nil {
		return err
	}
	service := renderer.NetworkServiceName(network)
	if _, err := r.systemctlRun(ctx, "stop", service); err != nil && !unitUnknown(err) {
		return fmt.Errorf("stopping %s: %w", service, err)
	}
	existing, _, err := r.listNetworks(ctx)
	if err != nil {
		return err
	}
	if existing[network] {
		if _, err := r.podmanRun(ctx, "network", "rm", network); err != nil && !networkMissing(err) {
			return fmt.Errorf("removing network %s: %w", network, err)
		}
	}
	if err := removeIfExists(filepath.Join(r.unitDir, renderer.NetworkFileName(network))); err != nil {
		return fmt.Errorf("removing unit for network %s: %w", network, err)
	}
	return r.daemonReload(ctx)
}

// unitUnknown reports a systemctl error that means "no such unit": already
// stopped, as far as stopping is concerned.
func unitUnknown(err error) bool {
	return strings.Contains(err.Error(), "not loaded") || strings.Contains(err.Error(), "not found")
}

// networkMissing reports podman's error for a network that does not exist.
func networkMissing(err error) bool {
	return strings.Contains(err.Error(), "network not found") || strings.Contains(err.Error(), "no such network")
}
