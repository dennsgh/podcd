package reconciler

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/podcd/podcd/pkg/model"
	"github.com/podcd/podcd/pkg/planner"
	"github.com/podcd/podcd/pkg/runtime"
)

// RemoveResult is what one Remove or Prune call did, application by application.
type RemoveResult struct {
	// Removed are the applications actually stopped and removed.
	Removed []string
	// Networks are the networks removed, after the applications.
	Networks []string
	// Skipped are on the host but not managed by podcd; never touched.
	Skipped []string
	// Unverified are named only by container labels or a set-aside update marker; never touched.
	Unverified []string
	// InUse are the networks left because something that stays on the host uses them, each with why.
	InUse []string
	// NotFound were asked for by name but are not on this host at all.
	NotFound []string
	// Failed maps name (networks as "network <name>") to its error; removal continues past failures.
	Failed map[string]error
}

// Empty reports whether the result changed nothing.
func (r RemoveResult) Empty() bool { return len(r.Removed) == 0 && len(r.Networks) == 0 }

// OK reports whether nothing failed.
func (r RemoveResult) OK() bool { return len(r.Failed) == 0 }

// RemoveCandidates returns what Remove would act on: everything managed with
// all, otherwise the named applications (networks only with all).
func (e *Engine) RemoveCandidates(ctx context.Context, names []string, all bool) (apps, networks []string, actual model.ActualState, err error) {
	actual, err = e.rt.Inspect(ctx)
	if err != nil {
		return nil, nil, actual, err
	}
	if all {
		apps = managedNames(actual)
		networks, _ = removableNetworks(actual, apps, nil)
		return apps, networks, actual, nil
	}
	return names, nil, actual, nil
}

// Remove stops and removes managed applications without consulting Git.
func (e *Engine) Remove(ctx context.Context, names []string, all bool) (RemoveResult, error) {
	lock, err := Acquire(e.cfg.LockPath())
	if err != nil {
		return RemoveResult{Failed: map[string]error{}}, err
	}
	defer lock.Release()

	apps, networks, actual, err := e.RemoveCandidates(ctx, names, all)
	if err != nil {
		return RemoveResult{Failed: map[string]error{}}, err
	}
	res := e.removeApps(ctx, apps, networks, actual)
	if all {
		res.Unverified = Unverified(actual)
		_, inUse := removableNetworks(actual, apps, nil)
		res.InUse = append(res.InUse, inUse...)
		sort.Strings(res.InUse)
	}
	return res, nil
}

// PruneCandidates returns what a reconcile would delete: managed items Git no longer declares.
func (e *Engine) PruneCandidates(ctx context.Context) (apps, networks []string, actual model.ActualState, err error) {
	apps, networks, _, actual, err = e.pruneCandidates(ctx)
	return apps, networks, actual, err
}

// pruneCandidates also returns the networks Git dropped that stay, each with why.
func (e *Engine) pruneCandidates(ctx context.Context) (apps, networks, inUse []string, actual model.ActualState, err error) {
	desired, _, _, _, err := e.desiredState(ctx)
	if err != nil {
		return nil, nil, nil, model.ActualState{}, err
	}
	actual, err = e.rt.Inspect(ctx)
	if err != nil {
		return nil, nil, nil, actual, err
	}
	wanted := map[string]bool{}
	for _, app := range desired.Applications {
		wanted[app.Name] = true
	}
	for _, n := range managedNames(actual) {
		if !wanted[n] {
			apps = append(apps, n)
		}
	}
	wantedNet := map[string]bool{}
	for _, n := range desired.Networks {
		wantedNet[n.Name] = true
	}
	networks, inUse = removableNetworks(actual, apps, wantedNet)
	return apps, networks, inUse, actual, nil
}

// Prune removes only what podcd manages but Git no longer declares.
func (e *Engine) Prune(ctx context.Context) (RemoveResult, error) {
	lock, err := Acquire(e.cfg.LockPath())
	if err != nil {
		return RemoveResult{Failed: map[string]error{}}, err
	}
	defer lock.Release()

	apps, networks, inUse, actual, err := e.pruneCandidates(ctx)
	if err != nil {
		return RemoveResult{Failed: map[string]error{}}, err
	}
	res := e.removeApps(ctx, apps, networks, actual)
	res.Unverified, res.InUse = Unverified(actual), append(res.InUse, inUse...)
	sort.Strings(res.InUse)
	return res, nil
}

// removableNetworks splits the managed networks, but those of keep, into the ones to remove once the leaving
// applications are gone and the ones still in use. Nothing is updated, so a network an application staying on the
// host joins stays too. So does one a foreign application or a conflicting one, whose removal is refused, joins, and
// one a container that is not podcd's is attached to: as in a reconcile, they are its users.
func removableNetworks(actual model.ActualState, leaving []string, keep map[string]bool) (remove, inUse []string) {
	staying := map[string]bool{}
	for name, a := range actual.Apps {
		if !slices.Contains(leaving, name) || a.Conflict != "" {
			staying[name] = true
		}
	}
	for _, n := range managedNetworkNames(actual) {
		switch {
		case keep[n]:
		default:
			var why []string
			if apps := planner.Users(n, actual, staying); len(apps) > 0 {
				why = append(why, "application "+strings.Join(apps, ", ")+" uses it")
			}
			if c := actual.Networks[n].Attached; len(c) > 0 {
				why = append(why, attachedTo(c))
			}
			if len(why) == 0 {
				remove = append(remove, n)
				continue
			}
			inUse = append(inUse, n+" ("+strings.Join(why, "; ")+")")
		}
	}
	return remove, inUse
}

func attachedTo(containers []string) string {
	return fmt.Sprintf("container %q is attached", strings.Join(containers, `", "`))
}

// removeApps removes the named managed applications, then networks; caller holds the lock.
func (e *Engine) removeApps(ctx context.Context, targets, networks []string, actual model.ActualState) RemoveResult {
	res := RemoveResult{Failed: map[string]error{}}
	if len(targets) == 0 && len(networks) == 0 {
		return res
	}

	st, err := e.store.Load()
	if err != nil {
		e.log.Warn("could not read local state", "error", err)
	}

	seen := map[string]bool{}
	for _, name := range targets {
		if seen[name] {
			continue
		}
		seen[name] = true

		app, exists := actual.Apps[name]
		switch {
		case !exists:
			res.NotFound = append(res.NotFound, name)
		case app.Unverified():
			res.Unverified = append(res.Unverified, name)
		case !app.Managed:
			res.Skipped = append(res.Skipped, name)
		case app.Conflict != "":
			// Which file systemd runs is unknown, and removing one leaves the other: refused, as a reconcile does.
			res.Failed[name] = errors.New(app.Conflict)
		default:
			e.log.Warn("removing application", "app", name)
			if err := e.rt.Remove(ctx, name); err != nil {
				res.Failed[name] = err
				e.log.Error("could not remove application", "app", name, "error", err)
				continue
			}
			st.Forget(name)
			res.Removed = append(res.Removed, name)
		}
	}

	// Networks after the applications that were on them.
	for _, name := range networks {
		if seen["network "+name] {
			continue
		}
		seen["network "+name] = true
		net, ok := actual.Networks[name]
		if !ok || !net.Managed {
			continue
		}
		if net.Conflict != "" {
			res.Failed["network "+name] = errors.New(net.Conflict)
			continue
		}
		e.log.Warn("removing network", "network", name)
		err := e.rt.RemoveNetwork(ctx, name)
		var held *runtime.NetworkHeldError
		if errors.As(err, &held) && len(held.Containers) > 0 { // attached since the inspect: in use, as one seen before
			e.log.Warn("keeping the network", "network", name, "reason", held.Why())
			res.InUse = append(res.InUse, name+" ("+attachedTo(held.Containers)+")")
			continue
		}
		if held != nil {
			err = fmt.Errorf("%w; run the command again", err)
		}
		if err != nil {
			res.Failed["network "+name] = err
			e.log.Error("could not remove network", "network", name, "error", err)
			continue
		}
		res.Networks = append(res.Networks, name)
	}

	sort.Strings(res.Removed)
	sort.Strings(res.Networks)
	sort.Strings(res.Skipped)
	sort.Strings(res.Unverified)
	sort.Strings(res.NotFound)

	if len(res.Removed) > 0 {
		e.save(&st)
	}
	return res
}

// Err turns a result into the error a command should exit with.
func (r RemoveResult) Err() error {
	if len(r.Failed) > 0 {
		return fmt.Errorf("could not remove %d item(s)", len(r.Failed))
	}
	return nil
}

func managedNetworkNames(actual model.ActualState) []string {
	var out []string
	for _, n := range actual.NetworkNames() {
		if actual.Networks[n].Managed {
			out = append(out, n)
		}
	}
	return out
}

func managedNames(actual model.ActualState) []string {
	var out []string
	for _, n := range actual.Names() {
		if actual.Apps[n].Managed {
			out = append(out, n)
		}
	}
	return out
}

// Unverified names the applications only container labels or a set-aside update marker name: never removed.
func Unverified(actual model.ActualState) []string {
	var out []string
	for _, n := range actual.Names() {
		if actual.Apps[n].Unverified() {
			out = append(out, n)
		}
	}
	return out
}
