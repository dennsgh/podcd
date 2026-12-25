package reconciler

import (
	"context"
	"strings"
	"testing"
)

// noRestart makes the version of api on disk one that does not start again.
func noRestart(h *mxHost) { h.broken[h.apps["api"].ctr.spec] = true }

func running(h *mxHost, app string) bool {
	a := h.apps[app]
	return a != nil && a.ctr != nil && a.ctr.state == "running"
}

// front is recreated under api and cache, and api does not start again: cache does, web gets its update, and every
// pass fails with api alone.
func TestAFailedRestartStopsNoOtherApplication(t *testing.T) {
	fx := newMxFixture(t)
	for _, rt := range mxRuntimes {
		t.Run(rt, func(t *testing.T) {
			r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "subnet", host: "running", git: "none", out: "ok", limit: 1})
			noRestart(r.h)
			for pass := range 2 {
				r.pass("reconcile")
				if !running(r.h, "cache") || !r.runsGit("cache") || !r.runsGit("web") {
					t.Fatalf("pass %d: want cache running and web updated, got calls %v, error %s\n%s", pass, r.h.calls, r.lastErr, r.h.snapshot())
				}
				st, _ := r.store.Load()
				if !strings.Contains(r.lastErr, "restarting api: ") || !strings.Contains(r.lastErr, "unhealthy after reconcile: api ") || strings.Contains(r.lastErr, "cache") ||
					st.LastFailure == nil || !strings.Contains(st.LastFailure.Error, "restarting api: ") {
					t.Fatalf("pass %d: want the pass to fail with api alone, got %s, %+v", pass, r.lastErr, st.LastFailure)
				}
			}
			clear(r.h.broken)
			if r.pass("reconcile"); r.lastErr != "" || !running(r.h, "api") {
				t.Fatalf("want api back once it starts, got %s", r.lastErr)
			}
		})
	}
}

// The version of api on disk does not start again, and Git has another: podcd applies it in the same pass. Once that
// runs, the failed restart fails nothing. If it does not start either, the error names both.
func TestGitsVersionFollowsAFailedRestart(t *testing.T) {
	fx := newMxFixture(t)
	for _, rt := range mxRuntimes {
		for out, ok := range map[string]bool{"ok": true, "rolled-back": false} {
			t.Run(rt+"/"+out, func(t *testing.T) {
				r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "subnet", host: "running", git: "update", out: out, limit: 1})
				noRestart(r.h)
				r.pass("reconcile")
				if !running(r.h, "cache") || r.runsGit("api") != ok || (r.lastErr == "") != ok {
					t.Fatalf("want Git's version of api %v, got calls %v, error %s\n%s", ok, r.h.calls, r.lastErr, r.h.snapshot())
				}
				if !ok && (!strings.Contains(r.lastErr, "restarting api: ") || !strings.Contains(r.lastErr, "applying api: ")) {
					t.Fatalf("want both failures of api in the error, got %s", r.lastErr)
				}
			})
		}
	}
}

// A network change fails, and an update after it ends the pass: the error has both, and says which application is down.
func TestAnErrorThatEndsThePassKeepsTheFailedNetworkChanges(t *testing.T) {
	fx := newMxFixture(t)
	for _, rt := range mxRuntimes {
		for creates, want := range map[int][]string{
			1: {`network "front" stays pending: `, "podcd restored the previous network"},
			2: {`network "front" stays pending: `, `application "api" is down: `, `application "cache" is down: `},
		} {
			t.Run(rt+"/"+want[1], func(t *testing.T) {
				r := newMxRun(t, fx, mxCell{rt: rt, op: "reconcile", net: "subnet", host: "running", git: "none", out: "ok", limit: 1})
				web, _ := mxFind(r.desired, "web")
				r.h.outcome[web.SpecHash()] = "rolled-back"
				r.h.failCreates = creates
				r.pass("reconcile")
				if !strings.HasPrefix(r.lastErr, "applying web: ") { // podcd status shows the first line
					t.Fatalf("want what ended the pass first, got %s", r.lastErr)
				}
				st, _ := r.store.Load()
				for _, w := range want {
					if !strings.Contains(r.lastErr, w) || st.LastFailure == nil || !strings.Contains(st.LastFailure.Error, w) {
						t.Fatalf("want %q in the error, got %s\n%v", w, r.lastErr, r.h.calls)
					}
				}
			})
		}
	}
}

// cancelledRestart is a host on which a signal ends the pass during a restart.
type cancelledRestart struct{ *mxHost }

func (h cancelledRestart) Restart(ctx context.Context, _ string) error {
	h.cancel()
	return ctx.Err()
}

// A cancelled restart ends the pass: podcd probes nothing.
func TestACancelledRestartEndsThePass(t *testing.T) {
	fx := newMxFixture(t)
	r := newMxRun(t, fx, mxCell{rt: "podman", op: "reconcile", net: "none", host: "running", git: "none", out: "ok", limit: 1})
	r.pass("reconcile")
	r.h.stop("api") // its restart is all there is to do
	r.e.rt = cancelledRestart{r.h}
	if r.pass("reconcile"); !strings.Contains(r.lastErr, "restarting api: "+context.Canceled.Error()) || len(r.h.probed) > 0 {
		t.Fatalf("want the pass to end with the restart, got probes %v, error %s", r.h.probed, r.lastErr)
	}
}
