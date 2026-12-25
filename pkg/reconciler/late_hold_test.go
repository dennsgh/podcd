package reconciler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/podcd/podcd/pkg/model"
)

const strayOn = `container "stray" is attached and podcd does not manage it; remove it from the network to continue`

// did reports whether the host saw this runtime call in the last pass.
func did(h *mxHost, call string) bool { return slices.Contains(h.calls, call) }

// A container attached to a network after the pass inspected the host: the recreate is held as if the pass had seen
// it. Nothing on the network is stopped or restarted, the other applications go on, no failed recreate is recorded,
// and the next pass says the same. Once the container leaves, the next pass recreates the network.
func TestAContainerAttachedLateHoldsTheRecreate(t *testing.T) {
	fx := newMxFixture(t)
	why := "it must be recreated, but " + strayOn
	held := `network "front" is held: ` + why
	for _, rt := range mxRuntimes {
		for _, net := range []string{"subnet", "internal"} {
			t.Run(rt+"/"+net, func(t *testing.T) {
				r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: net, host: "attached-late", git: "update", out: "ok", limit: 1})
				h := r.h
				api, cache, unit := h.apps["api"].ctr, h.apps["cache"].ctr, string(h.nets["front"].unit)
				var first string
				for pass := range 2 {
					r.pass("reconcile")
					if len(h.netStops) > 0 || h.apps["api"].ctr != api || h.apps["cache"].ctr != cache || string(h.nets["front"].unit) != unit {
						t.Fatalf("pass %d: want front and what runs on it untouched, got stops %v, calls %v", pass, h.netStops, h.calls)
					}
					if !strings.Contains(r.lastErr, `application "api": `+held) || !strings.Contains(r.lastErr, `application "cache": `+held) || strings.Contains(r.lastErr, "stays pending") {
						t.Fatalf("pass %d: want front held, api and cache waiting on it, got %s", pass, r.lastErr)
					}
					if !slices.Equal(h.probed, []string{"web"}) {
						t.Fatalf("pass %d: want only web probed, got %v", pass, h.probed)
					}
					if pass == 0 {
						first = r.lastErr
					} else if r.lastErr != first {
						t.Fatalf("want a late hold to read as an early one:\n%s\n%s", first, r.lastErr)
					}
					st, _ := r.store.Load()
					if len(st.Networks) > 0 || st.Retained["front"] != "held: "+why || st.LastFailure == nil {
						t.Fatalf("pass %d: want the hold in the state, and no failed recreate, got %+v, %v", pass, st.Networks, st.Retained)
					}
				}
				if !r.runsGit("web") || len(r.violations) > 0 || !heldInPlan(r, "front", why) {
					t.Fatalf("want web updated and probed, and front held in the plan: %v\n%s", r.violations, strings.Join(r.log, "\n"))
				}

				h.onNet = nil
				delete(h.apps, "stray")
				r.pass("reconcile")
				if r.lastErr != "" || !did(h, "apply network front") || !r.runsGit("api") || !r.runsGit("cache") || len(r.violations) > 0 {
					t.Fatalf("want front recreated and its apps on Git's version: %s, %v\n%s", r.lastErr, r.violations, strings.Join(r.log, "\n"))
				}
			})
		}
	}
}

// The same on a network Git dropped: it stays, held with why, and podcd remove --all lists it as in use.
func TestAContainerAttachedLateHoldsTheRemoval(t *testing.T) {
	fx := newMxFixture(t)
	why := "Git dropped it, but " + strayOn
	for _, rt := range mxRuntimes {
		t.Run(rt+"/reconcile", func(t *testing.T) {
			r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "delete", host: "attached-late", git: "none", out: "ok", limit: 1})
			r.pass("reconcile")
			st, _ := r.store.Load()
			if !did(r.h, "remove network front") || r.h.nets["front"] == nil || r.lastErr != `network "front" is held: `+why || st.Retained["front"] != "held: "+why {
				t.Fatalf("want front held and listed, got %q, %v\n%s", r.lastErr, st.Retained, strings.Join(r.log, "\n"))
			}
			if !r.runsGit("api") || len(r.violations) > 0 || !heldInPlan(r, "front", why) {
				t.Fatalf("want api moved off front, front held in the plan: %v\n%s", r.violations, strings.Join(r.log, "\n"))
			}
		})
		t.Run(rt+"/prune", func(t *testing.T) {
			r := newMxRun(t, fx, mxCell{rt: rt, op: "prune", net: "rename-new", host: "attached-late", git: "none", out: "ok", limit: 1})
			delete(r.h.apps, "api") // nothing of podcd is left on front
			delete(r.h.apps, "cache")
			res, err := r.e.Prune(context.Background())
			if err != nil || !res.OK() || !did(r.h, "remove network front") || !slices.Equal(res.InUse, []string{`front (container "stray" is attached)`}) || r.h.nets["front"] == nil {
				t.Fatalf("want front left as in use, got %+v, %v", res, err)
			}
		})
		t.Run(rt+"/remove --all", func(t *testing.T) {
			r := newMxRun(t, fx, mxCell{rt: rt, op: "remove-all", net: "none", host: "attached-late", git: "none", out: "ok", limit: 1})
			res, err := r.e.Remove(context.Background(), nil, true)
			if err != nil || !res.OK() || !slices.Equal(res.InUse, []string{`front (container "stray" is attached)`}) || !slices.Equal(res.Networks, []string{"back"}) || r.h.nets["front"] == nil {
				t.Fatalf("want back removed and front left as in use, got %+v, %v", res, err)
			}
		})
	}
}

// A dropped network a late container holds keeps its subnet: the network of Git that takes it over is held too, and
// never tried.
func TestALateHoldKeepsTheSubnetFromTheNextNetwork(t *testing.T) {
	fx := newMxFixture(t)
	for _, rt := range mxRuntimes {
		t.Run(rt, func(t *testing.T) {
			r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "rename-same", host: "attached-late", git: "none", out: "ok", limit: 1})
			h := r.h
			delete(h.apps, "api") // nothing of podcd is left on front: its removal is planned, and front2 after it
			delete(h.apps, "cache")
			r.pass("reconcile")
			first := r.lastErr
			front2 := `network "front2" is held: it needs subnet 10.89.1.0/24, which network "front" keeps while container "stray" is attached; give "front2" another subnet`
			if !did(h, "remove network front") || did(h, "apply network front2") || h.nets["front2"] != nil {
				t.Fatalf("want front2 not tried, got calls %v", h.calls)
			}
			if !strings.Contains(first, `network "front" is held: Git dropped it, but `+strayOn) || !strings.Contains(first, `application "api": `+front2) || h.apps["api"] != nil {
				t.Fatalf("want both networks held and api waiting, got %s", first)
			}
			if !r.runsGit("cache") || !r.runsGit("web") {
				t.Fatalf("want the others applied: %s", first)
			}
			if r.pass("reconcile"); r.lastErr != first {
				t.Fatalf("want the next pass to say the same:\n%s\n%s", first, r.lastErr)
			}
		})
	}
}

// api is on two networks, extra then front, and Git changes both.
func TestALateHoldUnderAnApplicationOnTwoNetworks(t *testing.T) {
	fx := newMxFixture(t)
	run := func(t *testing.T, rt, on string) *mxRun {
		r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "both", host: "running", git: "update", out: "ok", limit: 1})
		r.h.onNet = func(name string) {
			if name == on {
				r.h.attach(name)
			}
		}
		return r
	}
	for _, rt := range mxRuntimes {
		t.Run(rt+"/the first is held, so is the second", func(t *testing.T) {
			r := run(t, rt, "extra")
			api, cache := r.h.apps["api"].ctr, r.h.apps["cache"].ctr
			r.pass("reconcile")
			if len(r.h.netStops) > 0 || did(r.h, "apply network front") || r.h.apps["api"].ctr != api || r.h.apps["cache"].ctr != cache || len(r.violations) > 0 {
				t.Fatalf("want nothing on either network stopped, got calls %v, %v", r.h.calls, r.violations)
			}
			if !strings.Contains(r.lastErr, `network "extra" is held: it must be recreated, but `+strayOn) ||
				!strings.Contains(r.lastErr, `network "front" is held: it must be recreated, but application "api" on it waits for network "extra", which is held`) {
				t.Fatalf("want both networks held, got %s", r.lastErr)
			}
		})
		t.Run(rt+"/the first is recreated, so the application restarts", func(t *testing.T) {
			r := run(t, rt, "front")
			cache := r.h.apps["cache"].ctr
			r.pass("reconcile")
			api := r.h.apps["api"].ctr
			restarts := len(slices.DeleteFunc(slices.Clone(r.h.calls), func(c string) bool { return c != "restart api" }))
			if restarts != 1 || api == nil || api.state != "running" || api.nets["extra"] != r.h.nets["extra"].gen || r.h.nets["extra"].subnet != "10.89.6.0/24" {
				t.Fatalf("want extra recreated and api running on it, got calls %v\n%s", r.h.calls, r.h.snapshot())
			}
			// The stop is extra's, before front was tried; the restart recovers from it and is nothing done to front.
			if len(r.h.netStops) != 1 || r.h.netStops[0].op != "apply network extra" || len(r.violations) > 0 {
				t.Fatalf("want api stopped once, by extra's recreate, got %v, %v", r.h.netStops, r.violations)
			}
			if r.h.apps["cache"].ctr != cache || r.runsGit("api") || !strings.Contains(r.lastErr, `application "api": network "front" is held: `) || !slices.Contains(r.h.probed, "api") {
				t.Fatalf("want cache untouched, api at its old version and probed, front held: %s\n%s", r.lastErr, strings.Join(r.log, "\n"))
			}
		})
		t.Run(rt+"/the first fails and is restored, so the application restarts", func(t *testing.T) {
			r := run(t, rt, "front")
			r.h.failCreates = 1
			r.pass("reconcile")
			if api := r.h.apps["api"].ctr; !did(r.h, "restart api") || api == nil || api.state != "running" ||
				!strings.Contains(r.lastErr, `network "extra" stays pending`) || !strings.Contains(r.lastErr, `network "front" is held: `) {
				t.Fatalf("want api running again on the restored network, got calls %v, error %s", r.h.calls, r.lastErr)
			}
		})
	}
	for _, rt := range mxRuntimes {
		t.Run(rt+"/an application that was down waits", func(t *testing.T) { // extra's recreate did not stop it
			for host, on := range map[string]string{"from the start": "", "late": "front"} {
				r := run(t, rt, on)
				api, unit := r.h.apps["api"], string(r.h.apps["api"].unit)
				api.ctr = nil
				if on == "" {
					r.h.attach("front")
				}
				r.pass("reconcile")
				if api.ctr != nil || string(api.unit) != unit || !strings.Contains(r.lastErr, `application "api": network "front" is held: `) || len(r.violations) > 0 {
					t.Fatalf("attached %s: want api left as it is, for front is held, got calls %v, error %s, %v", host, r.h.calls, r.lastErr, r.violations)
				}
			}
		})
	}
	t.Run("podman/an interrupted update under a recreated network still runs", func(t *testing.T) {
		r := run(t, "podman", "front")
		a := r.h.apps["api"] // killed after the new version started, before its marker went
		a.marker = &mxMarker{unit: a.unit, manifest: a.manifest, newUnit: []byte("the unit the update writes"), wasRunning: true}
		r.pass("reconcile")
		if a.ctr == nil || a.ctr.state != "running" || a.marker != nil || len(r.h.netStops) != 1 {
			t.Fatalf("want api, which the recreate of extra stopped, running again: %v\n%s", r.h.calls, r.h.snapshot())
		}
		// On the version it had: Git's waits for front, and the next pass, which sees the container, says the same.
		first := r.lastErr
		if r.runsGit("api") || !strings.Contains(first, `application "api": network "front" is held: `) || len(r.violations) > 0 {
			t.Fatalf("want Git's version of api waiting for front, got calls %v, error %s, %v", r.h.calls, first, r.violations)
		}
		if r.pass("reconcile"); r.lastErr != first {
			t.Fatalf("want the next pass to say the same:\n%s\n%s", first, r.lastErr)
		}
	})
	t.Run("podman/an interrupted update under a network that was restored still runs", func(t *testing.T) {
		r := run(t, "podman", "")
		a := r.h.apps["api"]
		a.marker = &mxMarker{unit: a.unit, manifest: a.manifest, newUnit: []byte("the unit the update writes"), wasRunning: true}
		r.h.failCreates = 1 // of extra; front is recreated
		r.pass("reconcile")
		if a.ctr == nil || a.ctr.state != "running" || r.runsGit("api") || !strings.Contains(r.lastErr, `application "api" waits for network "extra"`) {
			t.Fatalf("want api running on the version it had, got calls %v, error %s\n%s", r.h.calls, r.lastErr, r.h.snapshot())
		}
	})
	for _, interrupted := range []bool{false, true} { // with a restart planned, and with none
		t.Run(fmt.Sprintf("podman/an application on a lost network is reported down once, its update interrupted: %v", interrupted), func(t *testing.T) {
			r := run(t, "podman", "")
			if a := r.h.apps["api"]; interrupted {
				a.marker = &mxMarker{unit: a.unit, manifest: a.manifest, newUnit: []byte("the unit the update writes"), wasRunning: true}
			}
			r.h.failCreates = 2
			r.pass("reconcile")
			if did(r.h, "restart api") || strings.Count(r.lastErr, `application "api" is down`) != 1 {
				t.Fatalf("want api reported down once, got calls %v, error %s", r.h.calls, r.lastErr)
			}
		})
	}
}

// One hold can bring the next: zold, which Git dropped, is held for a late container and keeps the subnet front is to
// get, so front is held, and extra with it, for api is on both. extra sorts before front: all are held before any runs.
func TestALateHoldBringsTheNextOnesAtOnce(t *testing.T) {
	fx := newMxFixture(t)
	for _, rt := range mxRuntimes {
		t.Run(rt, func(t *testing.T) {
			r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "both", host: "running", git: "none", out: "ok", limit: 1})
			h := r.h
			old, err := h.rend.RenderNetwork(model.Network{Name: "zold", Subnet: "10.89.5.0/24"})
			if err != nil {
				t.Fatal(err)
			}
			h.nets["zold"] = &mxNet{unit: old.Content, subnet: "10.89.5.0/24", exists: true, gen: 1}
			h.onNet = func(name string) {
				if name == "zold" {
					h.attach(name)
				}
			}
			api, cache := h.apps["api"].ctr, h.apps["cache"].ctr
			r.pass("reconcile")
			first := r.lastErr
			if len(h.netStops) > 0 || did(h, "apply network extra") || did(h, "apply network front") || h.apps["api"].ctr != api || h.apps["cache"].ctr != cache || len(r.violations) > 0 {
				t.Fatalf("want nothing stopped, got calls %v, %v", h.calls, r.violations)
			}
			for _, held := range []string{`network "zold" is held: Git dropped it, but ` + strayOn, `network "front" is held: it needs subnet 10.89.5.0/24`, `network "extra" is held: it must be recreated, but application "api" on it waits for network "front", which is held`} {
				if !strings.Contains(first, held) {
					t.Fatalf("want %q, got %s", held, first)
				}
			}
			if r.pass("reconcile"); r.lastErr != first || len(h.netStops) > 0 {
				t.Fatalf("want the next pass to say the same and stop nothing:\n%s\n%s", first, r.lastErr)
			}
		})
	}
}

// A runtime may report no networks at all; a hold of one records its containers all the same.
func TestALateHoldOnAHostWithoutNetworks(t *testing.T) {
	l := newLateHolds(model.DesiredState{}, model.ActualState{}, model.Plan{}, slog.New(slog.DiscardHandler))
	l.attached("front", []string{"stray"})
	l.attached("front", nil) // podcd could not verify it: no word that the container left
	if l.hold("front", "why"); l.networks["front"] == nil || consumers("front", l.actual) != `container "stray" is attached` {
		t.Fatalf("want front held with its container, got %v, %+v", l.networks, l.actual.Networks)
	}
}

// The matrix's invariant 10 itself: which stops of an application on a held network it allows.
func TestInvariant10AllowsOnlyAStopFromBeforeTheHold(t *testing.T) {
	const held = `network "front" is held: why`
	for name, tc := range map[string]struct {
		calls []string
		op    string // the network operation that stopped api, which is on front and extra
		allow bool
		plan  string // the reason of front's action in the plan
	}{
		"another network's recreate, then front is tried and held": {calls: []string{"apply network extra", "apply network front", "restart api"}, op: "apply network extra", allow: true},
		"another network's recreate, then front's removal is held": {calls: []string{"apply network extra", "remove network front", "restart api"}, op: "apply network extra", allow: true},
		"front's own recreate":                                        {calls: []string{"apply network extra", "apply network front", "restart api"}, op: "apply network front", allow: false},
		"front's own removal":                                         {calls: []string{"remove network front"}, op: "remove network front", allow: false},
		"another network's recreate after the hold":                   {calls: []string{"apply network front", "apply network other", "restart api"}, op: "apply network other", allow: false},
		"another network's recreate under a hold the pass began with": {calls: []string{"apply network extra", "restart api"}, op: "apply network extra", allow: false},
		"a hold the plan began with, on a network tried all the same": {calls: []string{"apply network extra", "apply network front", "restart api"}, op: "apply network extra", plan: "held: why"},
	} {
		t.Run(name, func(t *testing.T) {
			r := &mxRun{h: newMxHost(false), lastPlan: model.Plan{Actions: []model.Action{{Kind: model.KindNetwork, App: "front", Reason: tc.plan}}}}
			r.h.calls, r.h.netStops = tc.calls, []mxStop{{app: "api", op: tc.op, nets: []string{"extra", "front"}}}
			r.checkHeld(held)
			if (len(r.violations) == 0) != tc.allow {
				t.Fatalf("want allowed %v, got %v", tc.allow, r.violations)
			}
		})
	}
}

// The matrix's invariant 10 on what the pass error says of a hold.
func TestInvariant10ReadsThePassError(t *testing.T) {
	const front = `network "front" is held: why`
	for name, tc := range map[string]struct {
		calls []string
		held  []string
		err   string
		allow bool
	}{
		"a hold it reports":                           {held: []string{"front"}, err: front, allow: true},
		"a hold it does not report":                   {held: []string{"front"}, err: `network "back" is held: why`},
		"an application that waits is applied":        {calls: []string{"apply network front", "apply api 1234"}, err: `application "api": ` + front},
		"another application is applied":              {calls: []string{"apply network front", "apply web 1234"}, err: `application "api": ` + front, allow: true},
		"a version on disk is restarted, not applied": {calls: []string{"restart api"}, err: `application "api": ` + front, allow: true},
	} {
		t.Run(name, func(t *testing.T) {
			r := &mxRun{h: newMxHost(false)}
			r.h.calls, r.h.heldNets = tc.calls, tc.held
			r.checkHoldsReported(tc.err)
			if (len(r.violations) == 0) != tc.allow {
				t.Fatalf("want allowed %v, got %v", tc.allow, r.violations)
			}
		})
	}
}

// podcd cannot read the host right before a recreate: it does not guess. The network is held, nothing is stopped and
// no failed recreate is recorded, so the next pass goes on.
func TestANetworkPodcdCannotCheckIsHeld(t *testing.T) {
	fx := newMxFixture(t)
	for _, rt := range mxRuntimes {
		t.Run(rt, func(t *testing.T) {
			r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "subnet", host: "running", git: "none", out: "ok", limit: 1})
			h := r.h
			h.onNet = func(string) { h.inspectErr = errors.New("injected: cannot connect") }
			r.pass("reconcile")
			st, _ := r.store.Load()
			if len(h.netStops) > 0 || did(h, "restart api") || len(st.Networks) > 0 ||
				!strings.Contains(r.lastErr, `network "front" is held: it must be recreated, but podcd could not verify which containers are attached to it (injected: cannot connect); podcd tries again on the next pass`) {
				t.Fatalf("want front held and nothing stopped, got calls %v, error %s", h.calls, r.lastErr)
			}
			if strings.Contains(r.lastErr, "is attached") || strings.Contains(r.lastErr, "stays pending") || !r.runsGit("web") {
				t.Fatalf("want no container claimed, no failed recreate and web updated, got %s", r.lastErr)
			}
			h.onNet, h.inspectErr = nil, nil
			r.pass("reconcile")
			if r.lastErr != "" || !r.runsGit("api") || h.nets["front"].subnet != "10.89.5.0/24" {
				t.Fatalf("want front recreated on the next pass, got %s", r.lastErr)
			}
		})
		t.Run(rt+"/remove --all", func(t *testing.T) {
			r := newMxRun(t, fx, mxCell{rt: rt, op: "remove-all", net: "none", host: "running", git: "none", out: "ok", limit: 1})
			r.h.onNet = func(string) { r.h.inspectErr = errors.New("injected: cannot connect") }
			res, err := r.e.Remove(context.Background(), nil, true)
			want := `network "front" is held: podcd could not verify which containers are attached to it (injected: cannot connect); run the command again`
			if err != nil || res.OK() || fmt.Sprint(res.Failed["network front"]) != want || r.h.nets["front"] == nil {
				t.Fatalf("want front left and failed with %q, got %+v, %v", want, res, err)
			}
		})
		t.Run(rt+"/a cancelled pass", func(t *testing.T) { // it says nothing about the network
			r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "subnet", host: "running", git: "none", out: "ok", limit: 1})
			r.h.onNet = func(string) { r.h.cancel() }
			r.pass("reconcile")
			if len(r.h.netStops) > 0 || strings.Contains(r.lastErr, "is held") || !strings.Contains(r.lastErr, context.Canceled.Error()) {
				t.Fatalf("want the pass cancelled and nothing held or stopped, got calls %v, error %s", r.h.calls, r.lastErr)
			}
		})
		t.Run(rt+"/one that is gone is created, not held", func(t *testing.T) {
			r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "none", host: "running", git: "update", out: "ok", limit: 1})
			h := r.h
			h.nets["front"].exists = false // removed by hand, and what ran on it with it
			h.apps["api"].ctr, h.apps["cache"].ctr = nil, nil
			h.onNet = func(string) { h.inspectErr = errors.New("injected: cannot connect") }
			r.pass("reconcile")
			if !did(h, "start network front") || !h.nets["front"].exists || !r.runsGit("api") || !r.runsGit("cache") || strings.Contains(r.lastErr, "is held") {
				t.Fatalf("want front created and its applications running, got calls %v, error %s", h.calls, r.lastErr)
			}
		})
		t.Run(rt+"/only the network it cannot verify", func(t *testing.T) {
			r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "both", host: "running", git: "none", out: "ok", limit: 1})
			h := r.h
			delete(h.apps, "api") // nothing joins the two networks
			h.onNet = func(name string) {
				if h.inspectErr = nil; name == "extra" {
					h.inspectErr = errors.New("injected: cannot connect")
				}
			}
			r.pass("reconcile")
			if h.nets["extra"].subnet != "10.89.3.0/24" || h.nets["front"].subnet != "10.89.5.0/24" || !r.runsGit("cache") ||
				strings.Contains(r.lastErr, `network "front"`) || !strings.Contains(r.lastErr, `network "extra" is held: `) {
				t.Fatalf("want extra held and front recreated, got calls %v, error %s", h.calls, r.lastErr)
			}
		})
		t.Run(rt+"/a removal, and the network that takes its subnet", func(t *testing.T) {
			r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "rename-same", host: "running", git: "none", out: "ok", limit: 1})
			h := r.h
			delete(h.apps, "api")
			delete(h.apps, "cache")
			h.onNet = func(string) { h.inspectErr = errors.New("injected: cannot connect") }
			r.pass("reconcile")
			if h.nets["front"] == nil || did(h, "apply network front2") || !strings.Contains(r.lastErr, `which network "front" still has; podcd tries again on the next pass`) || strings.Contains(r.lastErr, "another subnet") {
				t.Fatalf("want both networks held, got calls %v, error %s", h.calls, r.lastErr)
			}
			h.onNet, h.inspectErr = nil, nil
			if r.pass("reconcile"); r.lastErr != "" || h.nets["front"] != nil || !r.runsGit("api") {
				t.Fatalf("want front removed and front2 created on the next pass, got %s", r.lastErr)
			}
		})
	}
}

// An application whose update waits for a network keeps running on the network it was to leave: that one stays.
func TestANetworkAWaitingApplicationIsStillOnStays(t *testing.T) {
	fx := newMxFixture(t)
	for _, rt := range mxRuntimes {
		t.Run(rt, func(t *testing.T) {
			r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "rename-new", host: "running", git: "none", out: "ok", limit: 1})
			h := r.h
			api := h.apps["api"].ctr
			h.failCreates = 1
			r.pass("reconcile")
			if h.apps["api"].ctr != api || h.nets["front"] == nil || did(h, "remove network front") || len(r.violations) > 0 ||
				!strings.Contains(r.lastErr, `application "api" waits for network "front2"`) {
				t.Fatalf("want api still running on front, got calls %v, error %s, %v", h.calls, r.lastErr, r.violations)
			}
			if st, _ := r.store.Load(); st.Retained["front"] != "kept: no longer needed by anything in Git, but application api on this host still uses it" {
				t.Fatalf("want podcd status to list front as kept, got %v", st.Retained)
			}
			r.pass("reconcile")
			if r.lastErr != "" || !r.runsGit("api") || h.nets["front"] != nil {
				t.Fatalf("want api moved to front2 and front removed, got %s", r.lastErr)
			}
		})
		t.Run(rt+"/a late hold", func(t *testing.T) { // api and cache leave front for back, which Git changes too
			r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "move", host: "running", git: "none", out: "ok", limit: 1})
			h := r.h
			old, err := h.rend.RenderNetwork(model.Network{Name: "back", Subnet: "10.89.7.0/24"})
			if err != nil {
				t.Fatal(err)
			}
			h.nets["back"].unit, h.nets["back"].subnet = old.Content, "10.89.7.0/24"
			h.onNet = func(name string) {
				if name == "back" {
					h.attach(name)
				}
			}
			api := h.apps["api"].ctr
			r.pass("reconcile")
			if len(h.netStops) > 0 || h.apps["api"].ctr != api || h.nets["front"] == nil || did(h, "remove network front") || len(r.violations) > 0 ||
				!strings.Contains(r.lastErr, `application "api": network "back" is held: `) {
				t.Fatalf("want api still running on front, got calls %v, error %s, %v", h.calls, r.lastErr, r.violations)
			}
			// front is kept, as in the next pass, which sees the container from the start: status, plan and error agree.
			const kept = "kept: no longer needed by anything in Git, but application api on this host still uses it"
			first := r.lastErr
			for pass := range 2 {
				if pass == 1 {
					r.pass("reconcile")
				}
				st, _ := r.store.Load()
				res, _ := r.e.Plan(context.Background())
				planned := slices.ContainsFunc(res.Plan.Actions, func(a model.Action) bool { return a.Kind == model.KindNetwork && a.App == "front" && a.Reason == kept })
				if st.Retained["front"] != kept || !planned || r.lastErr != first || strings.Contains(first, `network "front"`) {
					t.Fatalf("pass %d: want front kept in the status and the plan, and no part of the error, got %v, %v, %s", pass, st.Retained, res.Plan.Actions, r.lastErr)
				}
			}
			h.onNet = nil
			delete(h.apps, "stray")
			r.pass("reconcile")
			if st, _ := r.store.Load(); r.lastErr != "" || h.nets["front"] != nil || st.Retained["front"] != "" || !r.runsGit("api") {
				t.Fatalf("want api moved to back and front removed, got calls %v, error %s, %v", h.calls, r.lastErr, st.Retained)
			}
		})
	}
}
