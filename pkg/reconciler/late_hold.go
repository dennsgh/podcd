package reconciler

import (
	"cmp"
	"errors"
	"maps"
	"slices"

	"github.com/podcd/podcd/pkg/model"
	"github.com/podcd/podcd/pkg/planner"
)

// lateHolds are the networks the runtime held while the pass ran, for a container attached since the pass inspected
// the host, and what waits on them. They read as the holds and refusals refuseConflicts makes, so the next pass, which
// sees the container from the start, reports the same.
type lateHolds struct {
	desired  model.DesiredState
	actual   model.ActualState
	networks map[string]error // why each network is held
	apps     map[string]error // why each application of Git on one waits
}

func newLateHolds(desired model.DesiredState, actual model.ActualState) *lateHolds {
	return &lateHolds{desired: desired, actual: actual, networks: map[string]error{}, apps: map[string]error{}}
}

// attached records the containers the runtime found on a network.
func (l *lateHolds) attached(network string, containers []string) {
	cur := l.actual.Networks[network]
	cur.Attached = containers
	l.actual.Networks[network] = cur
}

// follows says why a network change waits on what is held already: an application that waits runs on the network, or
// the network needs the subnet of a dropped one that stays. Empty when it does not.
func (l *lateHolds) follows(a model.Action) string {
	if a.Network == nil || len(l.networks) == 0 {
		return ""
	}
	if apps := planner.Users(a.App, l.actual, l.apps); a.Type == model.ActionUpdate && len(apps) > 0 {
		return mustRecreate + refusedUse(apps)
	}
	for _, m := range slices.Sorted(maps.Keys(l.networks)) {
		wanted := slices.ContainsFunc(l.desired.Networks, func(n model.Network) bool { return n.Name == m })
		if !wanted && a.Network.Subnet != "" && planner.OnDiskSubnet(l.actual.Networks[m].UnitContent) == a.Network.Subnet {
			return subnetKept(*a.Network, m, cmp.Or(consumers(m, l.actual), "podcd holds it"))
		}
	}
	return ""
}

// hold holds a network, and with it the applications of Git on it.
func (l *lateHolds) hold(network, why string) {
	l.networks[network] = heldError(network, why)
	for _, app := range l.desired.Applications {
		if slices.Contains(app.Networks, network) {
			l.apps[app.Name] = errors.Join(l.apps[app.Name], l.networks[network])
		}
	}
}
