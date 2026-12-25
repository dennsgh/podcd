package reconciler

import (
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"

	"github.com/podcd/podcd/pkg/model"
	"github.com/podcd/podcd/pkg/planner"
)

// lateHolds are the networks the runtime held while the pass ran, for a container attached since the pass inspected
// the host, and what waits on them. They read as the holds and refusals refuseConflicts makes, so the next pass, which
// sees the container from the start, reports the same.
type lateHolds struct {
	desired  model.DesiredState
	actual   model.ActualState
	planned  []model.Action    // the network changes the pass has not started
	networks map[string]error  // why each network is held
	apps     map[string]error  // why each application of Git on one waits
	waits    map[string]string // the first held network it waits for
	log      *slog.Logger
}

func newLateHolds(desired model.DesiredState, actual model.ActualState, plan model.Plan, log *slog.Logger) *lateHolds {
	l := &lateHolds{desired: desired, actual: actual, networks: map[string]error{}, apps: map[string]error{}, waits: map[string]string{}, log: log}
	for _, a := range plan.Actions {
		if a.Kind == model.KindNetwork && a.Type != model.ActionNoOp {
			l.planned = append(l.planned, a)
		}
	}
	return l
}

// start takes a network change off the planned ones: once it runs, no other hold can stop it.
func (l *lateHolds) start(network string) {
	l.planned = slices.DeleteFunc(l.planned, func(a model.Action) bool { return a.App == network })
}

// attached records the containers the runtime found on a network, if any.
func (l *lateHolds) attached(network string, containers []string) {
	if len(containers) == 0 {
		return
	}
	if l.actual.Networks == nil {
		l.actual.Networks = map[string]model.ActualNetwork{}
	}
	cur := l.actual.Networks[network]
	cur.Attached = containers
	l.actual.Networks[network] = cur
}

// follows says why a network change waits on what is held already: an application that waits runs on the network, or
// the network needs the subnet of a dropped one that stays. Empty when it does not.
func (l *lateHolds) follows(a model.Action) string {
	if a.Network == nil {
		return ""
	}
	if apps := planner.Users(a.App, l.actual, l.apps); a.Type == model.ActionUpdate && len(apps) > 0 {
		why := make([]string, 0, len(apps))
		for _, app := range apps {
			why = append(why, waitsFor(app, l.waits[app]))
		}
		return mustRecreate + strings.Join(why, "; ")
	}
	for _, m := range slices.Sorted(maps.Keys(l.networks)) {
		wanted := slices.ContainsFunc(l.desired.Networks, func(n model.Network) bool { return n.Name == m })
		if !wanted && a.Network.Subnet != "" && planner.OnDiskSubnet(l.actual.Networks[m].UnitContent) == a.Network.Subnet {
			if on := consumers(m, l.actual); on != "" {
				return subnetKept(*a.Network, m, on)
			}
			// podcd could not verify what is on it: nothing says that Git must change.
			return fmt.Sprintf("it needs subnet %s, which network %q still has; podcd tries again on the next pass", a.Network.Subnet, m)
		}
	}
	return ""
}

// hold holds a network, and at once every planned change that waits on it: one that ran first, for its name sorts
// first, would stop an application of a network held already.
func (l *lateHolds) hold(network, why string) {
	l.add(network, why)
	for more := true; more; {
		more = false
		for _, a := range l.planned {
			if l.networks[a.App] != nil {
				continue
			}
			if why := l.follows(a); why != "" {
				l.add(a.App, why)
				more = true
			}
		}
	}
}

// add holds one network, and with it the applications of Git on it.
func (l *lateHolds) add(network, why string) {
	l.log.Warn("holding the network", "network", network, "reason", why)
	l.networks[network] = heldError(network, why)
	for _, app := range l.desired.Applications {
		if slices.Contains(app.Networks, network) {
			if l.waits[app.Name] == "" {
				l.waits[app.Name] = network
			}
			l.apps[app.Name] = errors.Join(l.apps[app.Name], l.networks[network])
		}
	}
}
