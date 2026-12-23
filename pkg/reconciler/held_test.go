package reconciler

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/podcd/podcd/pkg/model"
)

// newMxRun seeds one matrix cell on a fresh fake host.
func newMxRun(t *testing.T, fx *mxFixture, c mxCell) *mxRun {
	t.Helper()
	h := newMxHost(c.rt == "docker")
	branch := mxBranch(c.net, c.git)
	e := newMxEngine(t, fx, h, branch)
	e.cfg.RetryLimit = c.limit
	r := &mxRun{c: c, e: e, h: h, store: e.store.(*mxStore), desired: fx.after[branch], retriedAt: map[string]time.Duration{}}
	fx.seed(t, c, h, r.store)
	return r
}

// heldInPlan reports whether the plan shows the network as held, with why.
func heldInPlan(r *mxRun, network, why string) bool {
	res, _ := r.e.Plan(context.Background())
	return slices.ContainsFunc(res.Plan.Actions, func(a model.Action) bool {
		return a.Kind == model.KindNetwork && a.App == network && a.Type == model.ActionNoOp && a.Reason == "held: "+why
	}) && !slices.ContainsFunc(res.Plan.Actions, func(a model.Action) bool {
		return a.Kind == model.KindNetwork && a.App == network && a.Type != model.ActionNoOp
	})
}

// A container that is not podcd's on a network Git changes: the network is held and nothing on it is stopped, pass
// after pass. The plan, the pass error, the status and the metrics say so. Once the container leaves, the network is
// recreated.
func TestANetworkUnderAContainerThatIsNotPodcdsIsHeld(t *testing.T) {
	fx := newMxFixture(t)
	why := `it must be recreated, but container "stray" is attached and podcd does not manage it; remove it from the network to continue`
	held := `network "front" is held: ` + why
	for _, rt := range mxRuntimes {
		t.Run(rt, func(t *testing.T) {
			r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "subnet", host: "invisible-on-net", git: "none", out: "ok", limit: 1})
			h := r.h
			api, cache := h.apps["api"].ctr, h.apps["cache"].ctr
			for pass := range 3 {
				r.pass("reconcile")
				if len(h.netStops) > 0 || strings.Contains(strings.Join(h.calls, ","), "network front") || h.apps["api"].ctr != api || h.apps["cache"].ctr != cache {
					t.Fatalf("pass %d: want nothing on front stopped, got stops %v, calls %v", pass, h.netStops, h.calls)
				}
				if !strings.Contains(r.lastErr, held) || !strings.Contains(r.lastErr, `application "api": `+held) {
					t.Fatalf("pass %d: want front held and api waiting on it, got %s", pass, r.lastErr)
				}
			}
			if len(r.violations) > 0 || !r.runsGit("web") {
				t.Fatalf("want web updated and no violation: %v\n%s", r.violations, strings.Join(r.log, "\n"))
			}
			if !heldInPlan(r, "front", why) {
				t.Error("plan: want front held, with why")
			}
			s, _ := r.e.Status(context.Background())
			if f := s.State.LastFailure; f == nil || !strings.Contains(f.Error, held) || !s.State.LastAttempt.At.Equal(f.At) ||
				strings.Join(s.Actual.Networks["front"].Attached, ",") != "stray" {
				t.Errorf("status: want the last attempt failed with the hold and the container listed, got %+v, %+v", f, s.Actual.Networks["front"])
			}
			var b strings.Builder
			if err := r.e.WriteMetrics(&b, "test"); err != nil || !strings.Contains(b.String(), `podcd_repository_behind{repository="infra"} 1`) {
				t.Errorf("metrics: want behind 1: %v", err)
			}

			delete(h.apps, "stray")
			r.pass("reconcile")
			if r.lastErr != "" || h.nets["front"].subnet != "10.89.5.0/24" || !r.runsGit("api") || !r.runsGit("cache") || len(r.violations) > 0 {
				t.Fatalf("want front recreated with Git's subnet and its apps running: %s, %v\n%s", r.lastErr, r.violations, strings.Join(r.log, "\n"))
			}
		})
	}
}

// A network Git dropped, with a container that is not podcd's still on it: a pruning pass holds it and says so, and
// podcd prune leaves it out.
func TestADroppedNetworkUnderAContainerThatIsNotPodcdsIsHeld(t *testing.T) {
	fx := newMxFixture(t)
	why := `Git dropped it, but container "stray" is attached and podcd does not manage it; remove it from the network to continue`
	for _, rt := range mxRuntimes {
		t.Run(rt, func(t *testing.T) {
			r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "delete", host: "running", git: "none", out: "ok", limit: 1})
			h := r.h
			h.apps["stray"] = &mxApp{foreign: true, ctr: &mxCtr{spec: "stray", state: "running", nets: map[string]int{"front": h.nets["front"].gen}, orphan: true}}
			for pass := range 2 {
				r.pass("reconcile")
				if strings.Contains(strings.Join(h.calls, ","), "network front") || !strings.Contains(r.lastErr, `network "front" is held: `+why) {
					t.Fatalf("pass %d: want front held and untouched, got calls %v, error %s", pass, h.calls, r.lastErr)
				}
			}
			if !r.runsGit("api") || len(r.violations) > 0 || !heldInPlan(r, "front", why) {
				t.Fatalf("want api moved off front, front held in the plan: %v\n%s", r.violations, strings.Join(r.log, "\n"))
			}
			if _, nets, _, err := r.e.PruneCandidates(context.Background()); err != nil || slices.Contains(nets, "front") {
				t.Errorf("prune: want front left out, got %v, %v", nets, err)
			}

			delete(h.apps, "stray")
			r.pass("reconcile")
			if r.lastErr != "" || h.nets["front"] != nil {
				t.Fatalf("want front removed once the container left: %s\n%s", r.lastErr, strings.Join(r.log, "\n"))
			}
		})
	}
}

// A recreate the runtime refuses, for a container attached after podcd checked the network again, changes a setting
// other than the subnet: the old unit is back, so the next pass still plans the change, sees the container and holds the
// network. It is never reported as up to date.
func TestAFailedRecreateOfAnotherSettingStaysPending(t *testing.T) {
	fx := newMxFixture(t)
	why := `it must be recreated, but container "stray" is attached and podcd does not manage it; remove it from the network to continue`
	for _, rt := range mxRuntimes {
		t.Run(rt, func(t *testing.T) {
			r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "internal", host: "running", git: "none", out: "ok", limit: 1})
			h := r.h
			h.onStop = h.attach
			old := h.nets["front"].unit

			r.pass("reconcile") // the one outage: nothing told the pass of the container
			if !strings.Contains(r.lastErr, `network "front" stays pending`) || string(h.nets["front"].unit) != string(old) ||
				h.apps["api"].ctr == nil || h.apps["cache"].ctr == nil || len(h.netStops) != 2 {
				t.Fatalf("want the recreate refused, the old unit back and both apps restarted: %s\n%s", r.lastErr, strings.Join(r.log, "\n"))
			}
			for pass := range 2 {
				r.pass("reconcile")
				if len(h.netStops) > 0 || !strings.Contains(r.lastErr, `network "front" is held: `+why) {
					t.Fatalf("pass %d: want front held and nothing stopped, got stops %v, error %q", pass, h.netStops, r.lastErr)
				}
			}
			if !heldInPlan(r, "front", why) {
				t.Error("plan: want front held, with why")
			}

			// The container left: the recreate that failed is not tried again by itself, podcd reconcile tries it.
			h.onStop = nil
			delete(h.apps, "stray")
			r.pass("reconcile")
			if len(h.netStops) > 0 || !strings.Contains(r.lastErr, `network "front" is held: its recreate failed (`) {
				t.Fatalf("want front held for the recreate that failed and nothing stopped, got stops %v, error %q", h.netStops, r.lastErr)
			}
			if _, err := r.e.Reconcile(context.Background(), Options{Manual: true}); err != nil || !h.nets["front"].internal || !r.runsGit("api") || !r.runsGit("cache") {
				t.Fatalf("want front recreated as Git has it and its apps running: %v\n%s", err, h.snapshot())
			}
		})
	}
}

// A recreate whose new network the runtime refuses, after the old one was removed. The previous network is created
// again and checked before anything is started on it: one outage. Later passes hold the network and stop nothing,
// until degradedRetryInterval has passed, Git changes the network, or podcd reconcile runs.
func TestAFailedRecreatePutsThePreviousNetworkBackAndIsNotRepeated(t *testing.T) {
	fx := newMxFixture(t)
	for _, rt := range mxRuntimes {
		t.Run(rt, func(t *testing.T) {
			r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "subnet", host: "running", git: "none", out: "ok", limit: 1})
			h := r.h
			h.failCreates = 1
			r.pass("reconcile")
			if !strings.Contains(r.lastErr, `network "front" stays pending`) || !strings.Contains(r.lastErr, "podcd restored the previous network") ||
				!h.nets["front"].exists || h.nets["front"].subnet != "10.89.1.0/24" || len(h.netStops) != 2 ||
				h.apps["api"].ctr == nil || h.apps["api"].ctr.state != "running" || h.apps["cache"].ctr == nil || h.apps["cache"].ctr.state != "running" {
				t.Fatalf("want the old network back and both apps started on it: %s\n%s", r.lastErr, h.snapshot())
			}
			for pass := range 3 {
				r.pass("reconcile")
				if len(h.netStops) > 0 || strings.Contains(strings.Join(h.calls, ","), "network front") ||
					!strings.Contains(r.lastErr, `network "front" is held: its recreate failed (`) || !strings.Contains(r.lastErr, "podcd reconcile tries it now") {
					t.Fatalf("pass %d: want front held and nothing stopped, got stops %v, calls %v, error %q", pass, h.netStops, h.calls, r.lastErr)
				}
			}
			res, _ := r.e.Plan(context.Background())
			if !slices.ContainsFunc(res.Plan.Actions, func(a model.Action) bool {
				return a.Kind == model.KindNetwork && a.App == "front" && a.Type == model.ActionNoOp && strings.HasPrefix(a.Reason, "held: its recreate failed (")
			}) {
				t.Errorf("plan: want front held, got %v", describeActions(res.Plan.Actions))
			}

			h.failCreates = 1
			r.store.advance(mxRetry) // due again: one more try, one more outage, held again
			r.pass("reconcile")
			if len(h.netStops) != 2 || !strings.Contains(r.lastErr, "podcd restored the previous network") {
				t.Fatalf("want one more try after degradedRetryInterval: stops %v, error %q", h.netStops, r.lastErr)
			}
			r.pass("reconcile")
			if len(h.netStops) > 0 || !strings.Contains(r.lastErr, `network "front" is held: its recreate failed (`) {
				t.Fatalf("want front held again, got stops %v, error %q", h.netStops, r.lastErr)
			}
			if _, err := r.e.Reconcile(context.Background(), Options{Manual: true}); err != nil || h.nets["front"].subnet != "10.89.5.0/24" || !r.runsGit("api") || !r.runsGit("cache") {
				t.Fatalf("podcd reconcile: want front recreated with Git's subnet and its apps running: %v\n%s", err, h.snapshot())
			}
			if st, _ := r.store.Load(); len(st.Networks) > 0 {
				t.Errorf("want the record of the failed recreate gone, got %+v", st.Networks)
			}
		})
	}
}

// The same, and the previous network cannot be created again either: nothing is started on a network that is gone,
// the pass says the network is lost and its applications are down, and it is not converged. The next pass has
// nothing left to stop and creates the network again.
func TestAFailedRecreateThatLosesTheNetworkStartsNothingOnIt(t *testing.T) {
	fx := newMxFixture(t)
	for _, rt := range mxRuntimes {
		t.Run(rt, func(t *testing.T) {
			r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "subnet", host: "running", git: "none", out: "ok", limit: 1})
			h := r.h
			down := func(name string) bool { return h.apps[name].ctr == nil || h.apps[name].ctr.state != "running" }
			h.failCreates = 2
			res, err := r.e.Reconcile(context.Background(), Options{})
			if err == nil || !strings.Contains(err.Error(), "podcd could not restore the previous network") ||
				!strings.Contains(err.Error(), `application "api" is down: a network it runs on is gone`) || !strings.Contains(err.Error(), `application "cache" is down`) {
				t.Fatalf("want the pass to say the network is lost and its applications down, got %v", err)
			}
			if h.nets["front"].exists || !down("api") || !down("cache") || strings.Contains(strings.Join(h.calls, ","), "restart") || len(res.Health) > 0 {
				t.Fatalf("want nothing started on the lost network and no health reported: calls %v, health %v\n%s", h.calls, res.Health, h.snapshot())
			}
			if s, _ := r.e.Status(context.Background()); s.State.LastFailure == nil || !s.State.LastAttempt.At.Equal(s.State.LastFailure.At) {
				t.Errorf("status: want the last attempt failed, got %+v", s.State.LastAttempt)
			}

			h.failCreates, h.calls, h.netStops = 1, nil, nil // the new network is refused again, the old one is created
			if _, err = r.e.Reconcile(context.Background(), Options{}); err == nil || !strings.Contains(err.Error(), "podcd restored the previous network") ||
				len(h.netStops) > 0 || !h.nets["front"].exists || h.nets["front"].subnet != "10.89.1.0/24" || down("api") || down("cache") {
				t.Fatalf("want the old network created and both apps started, nothing stopped: %v, stops %v\n%s", err, h.netStops, h.snapshot())
			}
			h.calls = nil
			if _, err = r.e.Reconcile(context.Background(), Options{}); err == nil || !strings.Contains(err.Error(), `network "front" is held: its recreate failed (`) ||
				strings.Contains(strings.Join(h.calls, ","), "network front") {
				t.Fatalf("want front held now that it exists again, got %v, calls %v", err, h.calls)
			}
		})
	}
}

// A network of Git that needs the subnet of a network in use is held: the network in use stays, nothing on it is
// stopped, and its applications keep their running version. Another subnet for the new network clears it.
func TestANetworkNeverTakesTheSubnetOfANetworkInUse(t *testing.T) {
	fx := newMxFixture(t)
	why := `it needs subnet 10.89.1.0/24, which network "front" keeps while "api" uses it; give "front2" another subnet`
	held := `network "front2" is held: ` + why
	for _, rt := range mxRuntimes {
		t.Run(rt, func(t *testing.T) {
			r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "rename-same", host: "running", git: "none", out: "ok", limit: 1})
			h := r.h
			api, cache := h.apps["api"].ctr, h.apps["cache"].ctr
			for pass := range 2 {
				r.pass("reconcile")
				if len(h.netStops) > 0 || strings.Contains(strings.Join(h.calls, ","), "network front") || h.apps["api"].ctr != api || h.apps["cache"].ctr != cache {
					t.Fatalf("pass %d: want front and what runs on it untouched, got stops %v, calls %v", pass, h.netStops, h.calls)
				}
				if !strings.Contains(r.lastErr, held) || !strings.Contains(r.lastErr, `application "api": `+held) {
					t.Fatalf("pass %d: want front2 held and api waiting on it, got %s", pass, r.lastErr)
				}
			}
			if len(r.violations) > 0 || !r.runsGit("web") || h.nets["front2"] != nil || !heldInPlan(r, "front2", why) {
				t.Fatalf("want web updated, front2 absent and held in the plan: %v\n%s", r.violations, strings.Join(r.log, "\n"))
			}
			if s, _ := r.e.Status(context.Background()); s.State.LastFailure == nil || !strings.Contains(s.State.LastFailure.Error, held) {
				t.Errorf("status: want the hold as the last failure, got %+v", s.State.LastFailure)
			}

			e := newMxEngine(t, fx, h, mxBranch("rename-new", "none")) // Git gives front2 its own subnet
			e.store = r.store
			r.e, r.desired = e, fx.after[mxBranch("rename-new", "none")]
			r.pass("reconcile")
			if r.lastErr != "" || h.nets["front"] != nil || h.nets["front2"] == nil || h.nets["front2"].subnet != "10.89.4.0/24" ||
				!r.runsGit("api") || !r.runsGit("cache") || len(r.violations) > 0 {
				t.Fatalf("want front2 created, both apps moved and front removed: %s, %v\n%s", r.lastErr, r.violations, strings.Join(r.log, "\n"))
			}
		})
	}
}

// A network recreate under an application that runs with no runnable version on disk, its manifest empty, is held:
// nothing is stopped. The application's own update goes first, on the network as it is, and clears the hold: the
// next pass recreates the network. An update that fails leaves the application running and the network held, and the
// pass error names both.
func TestANetworkUnderAnAppWithNoRunnableVersionIsHeld(t *testing.T) {
	fx := newMxFixture(t)
	why := `it must be recreated, but "api" runs with no runnable version on disk, so podcd updates it first`
	held := `network "front" is held: ` + why
	for _, rt := range mxRuntimes {
		t.Run(rt+"/the update clears it", func(t *testing.T) {
			r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "subnet", host: "manifest-empty", git: "none", out: "ok", limit: 1})
			h := r.h
			cache := h.apps["cache"].ctr
			if !heldInPlan(r, "front", why) {
				t.Fatal("plan: want front held, with why")
			}
			r.pass("reconcile")
			if len(h.netStops) > 0 || strings.Contains(strings.Join(h.calls, ","), "network front") || h.apps["cache"].ctr != cache ||
				!r.runsGit("api") || len(h.apps["api"].manifest) == 0 {
				t.Fatalf("want api updated on front as it is and nothing else on front stopped, got stops %v, calls %v", h.netStops, h.calls)
			}
			if !strings.Contains(r.lastErr, held) || !strings.Contains(r.lastErr, `application "cache": `+held) || strings.Contains(r.lastErr, `application "api"`) {
				t.Fatalf("want front held, cache waiting on it and api not refused, got %s", r.lastErr)
			}
			r.pass("reconcile")
			if r.lastErr != "" || h.nets["front"].subnet != "10.89.5.0/24" || !r.runsGit("api") || !r.runsGit("cache") || len(r.violations) > 0 {
				t.Fatalf("want front recreated with Git's subnet and its apps running: %s, %v\n%s", r.lastErr, r.violations, strings.Join(r.log, "\n"))
			}
		})
		t.Run(rt+"/an unhealthy update says so beside the hold", func(t *testing.T) {
			r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "subnet", host: "manifest-empty", git: "none", out: "exits", limit: 1})
			r.pass("reconcile")
			if len(r.h.netStops) > 0 || !strings.Contains(r.lastErr, "unhealthy") || !strings.Contains(r.lastErr, held) {
				t.Fatalf("want nothing on front stopped, and the health failure and the hold in the pass error, got stops %v, error %s", r.h.netStops, r.lastErr)
			}
		})
		t.Run(rt+"/a failed update keeps it", func(t *testing.T) {
			r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "subnet", host: "manifest-empty", git: "none", out: "fail-pre", limit: 1})
			h := r.h
			api, cache := h.apps["api"].ctr, h.apps["cache"].ctr
			for pass := range 3 {
				r.pass("reconcile")
				if len(h.netStops) > 0 || strings.Contains(strings.Join(h.calls, ","), "network front") || h.apps["api"].ctr != api ||
					api.state != "running" || h.apps["cache"].ctr != cache || h.nets["front"].subnet != "10.89.1.0/24" {
					t.Fatalf("pass %d: want front and what runs on it untouched, got stops %v, calls %v", pass, h.netStops, h.calls)
				}
				if !strings.Contains(r.lastErr, "applying api: ") || !strings.Contains(r.lastErr, held) {
					t.Fatalf("pass %d: want the failed update and the hold in the pass error, got %s", pass, r.lastErr)
				}
			}
			if len(r.violations) > 0 || !heldInPlan(r, "front", why) {
				t.Fatalf("want no violation and front held in the plan: %v\n%s", r.violations, strings.Join(r.log, "\n"))
			}
		})
	}
}

// podcd status lists a network the last pass left as it is, with why: kept by a pass that succeeded, held by one
// that failed, and no longer once it is gone.
func TestStatusListsTheNetworksAPassLeft(t *testing.T) {
	fx := newMxFixture(t)
	r := newMxRun(t, fx, mxCell{rt: "podman", op: "reconcile", net: "delete", host: "running", git: "none", out: "ok", limit: 1})
	h := r.h
	retained := func() map[string]string {
		s, _ := r.e.Status(context.Background())
		return s.State.Retained
	}
	off, on := false, true
	r.e.cfg.Prune = &off
	r.pass("reconcile")
	r.pass("reconcile")
	if got := retained(); r.lastErr != "" || len(got) != 1 || got["front"] != "no longer needed by anything in Git, but pruning is disabled" {
		t.Fatalf("pruning off: want the pass to succeed and front listed as kept, got %q, %v", r.lastErr, got)
	}
	r.e.cfg.Prune = &on
	h.apps["stray"] = &mxApp{foreign: true, ctr: &mxCtr{spec: "stray", state: "running", nets: map[string]int{"front": h.nets["front"].gen}, orphan: true}}
	r.pass("reconcile")
	if got := retained(); r.lastErr == "" || !strings.HasPrefix(got["front"], `held: Git dropped it, but container "stray" is attached`) {
		t.Fatalf("a container on it: want the pass to fail and front listed as held, got %q, %v", r.lastErr, got)
	}
	delete(h.apps, "stray")
	r.pass("reconcile")
	if got := retained(); r.lastErr != "" || h.nets["front"] != nil || len(got) != 0 {
		t.Fatalf("want front removed and no longer listed, got %q, %v", r.lastErr, got)
	}
}
