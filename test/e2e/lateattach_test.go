package e2e

// A container attaches to a network after the pass inspected the host, and right before podcd recreates or removes
// that network. The same story runs on podman and on docker.

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/podcd/podcd/pkg/config"
	"github.com/podcd/podcd/pkg/reconciler"
	"github.com/podcd/podcd/pkg/renderer"
)

const (
	lateHost  = "podcd-e2e-late-host"
	lateOne   = "podcd-e2e-late-one" // on lateFirst
	lateTwo   = "podcd-e2e-late-two" // on lateFirst and lateOther
	lateFirst = "e2e-late-a"         // podcd changes it before lateOther
	lateOther = "e2e-late-b"
	lateStray = "podcd-e2e-late-stray" // the container that is not podcd's
)

func TestLateAttachEndToEnd(t *testing.T) { lateAttach(t, podmanLate(t)) }

func TestDockerLateAttachEndToEnd(t *testing.T) { lateAttach(t, dockerLate(t)) }

// podmanLate is this user's podman, and removes the applications and networks of these tests at the end.
func podmanLate(t *testing.T) lateRuntime {
	t.Helper()
	if os.Getenv("PODCD_E2E") != "1" {
		t.Skip("set PODCD_E2E=1 to run the end-to-end test (it starts real containers)")
	}
	requireTools(t)
	digest := imageDigest(t)
	unitDir := userUnitDir(t)
	t.Cleanup(func() {
		for _, app := range []string{lateOne, lateTwo} {
			_ = exec.Command("systemctl", "--user", "stop", renderer.ServiceName(app)).Run()
			_ = os.Remove(filepath.Join(unitDir, renderer.KubeFileName(app)))
			_ = exec.Command("podman", "pod", "rm", "--force", "--time", "5", app).Run()
		}
		for _, network := range []string{lateFirst, lateOther} {
			_ = exec.Command("systemctl", "--user", "stop", renderer.NetworkServiceName(network)).Run()
			_ = os.Remove(filepath.Join(unitDir, renderer.NetworkFileName(network)))
			_ = exec.Command("podman", "network", "rm", network).Run()
		}
		_ = exec.Command("systemctl", "--user", "daemon-reload").Run()
	})
	cfg := config.DefaultAgentConfig()
	cfg.StateDir = t.TempDir()
	cfg.UnitDir = unitDir
	return lateRuntime{
		bin: "podman", cfg: cfg, unitDir: unitDir, digest: digest,
		appFilter: "pod=", subnet: "{{(index .Subnets 0).Subnet}}",
		// Only the network's own service: a plain stop takes the pods that require it down too.
		deactivate: func(network string) {
			service := renderer.NetworkServiceName(network)
			runCmd(t, "systemctl", "--user", "stop", "--job-mode=ignore-dependencies", service)
			if out, _ := exec.Command("systemctl", "--user", "is-active", service).Output(); strings.TrimSpace(string(out)) != "inactive" {
				t.Fatalf("%s should be inactive, is %q", service, out)
			}
		},
	}
}

// dockerLate is the same on docker.
func dockerLate(t *testing.T) lateRuntime {
	t.Helper()
	requireDocker(t)
	digest := dockerImageDigest(t)
	t.Cleanup(func() {
		cleanupDocker(lateOne, lateTwo)
		_ = exec.Command("docker", "network", "rm", lateFirst, lateOther).Run()
	})
	cfg := config.DefaultAgentConfig()
	cfg.Runtime = "docker"
	cfg.StateDir = dockerStateDir(t)
	cfg.UnitDir = t.TempDir()
	cfg.Path = "(test)"
	return lateRuntime{
		bin: "docker", cfg: cfg, unitDir: filepath.Join(cfg.StateDir, "docker"), digest: digest,
		appFilter: "label=" + config.LabelApp + "=", subnet: "{{(index .IPAM.Config 0).Subnet}}",
	}
}

// lateRuntime is what differs between podman and docker.
type lateRuntime struct {
	bin, digest string
	cfg         config.AgentConfig
	unitDir     string               // where the runtime keeps a network's unit
	appFilter   string               // the ps filter for an application's containers, up to its name
	subnet      string               // the network inspect format for the subnet
	deactivate  func(network string) // stops the network's service and leaves the network; nil on docker, which has none
}

// containers identifies what runs for an application: a container podcd stopped has another ID or start time after.
func (rt lateRuntime) containers(t *testing.T, app string) string {
	t.Helper()
	ids := strings.Fields(runCmdOut(t, rt.bin, "ps", "--all", "--quiet", "--filter", rt.appFilter+app))
	if len(ids) < 2 {
		t.Fatalf("%s should run an infra and a workload container, got %v", app, ids)
	}
	out := strings.Split(strings.TrimSpace(runCmdOut(t, rt.bin, append([]string{"inspect", "--format", "{{.Id}} {{.State.StartedAt}} running={{.State.Running}}"}, ids...)...)), "\n")
	slices.Sort(out)
	return strings.Join(out, "\n")
}

func (rt lateRuntime) subnetOf(t *testing.T, network string) string {
	t.Helper()
	return strings.TrimSpace(runCmdOut(t, rt.bin, "network", "inspect", network, "--format", rt.subnet))
}

func (rt lateRuntime) networkExists(network string) bool {
	return exec.Command(rt.bin, "network", "inspect", network).Run() == nil
}

func (rt lateRuntime) unit(t *testing.T, network string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(rt.unitDir, renderer.NetworkFileName(network)))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// beforeChange runs a function once, right before podcd changes a network or restarts an application, by its name.
// podcd logs the change after it inspected the host and before it calls the runtime, which checks a network again.
type beforeChange struct{ do map[string]func() }

func (h *beforeChange) Enabled(context.Context, slog.Level) bool { return true }
func (h *beforeChange) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h *beforeChange) WithGroup(string) slog.Handler            { return h }

func (h *beforeChange) Handle(_ context.Context, r slog.Record) error {
	if !slices.Contains([]string{"update network", "removing network", "restarting application"}, r.Message) {
		return nil
	}
	r.Attrs(func(a slog.Attr) bool {
		if name := a.Value.String(); (a.Key == "network" || a.Key == "app") && h.do[name] != nil {
			do := h.do[name]
			delete(h.do, name)
			do()
		}
		return true
	})
	return nil
}

func lateAttach(t *testing.T, rt lateRuntime) {
	ctx := context.Background()

	// The runtime podcd calls: the real one, except that the listing of every container (podcd's own is filtered by
	// label) fails once while the file unreadable exists. That listing says what is attached to a network.
	bin, unreadable := t.TempDir(), filepath.Join(t.TempDir(), "unreadable")
	path, err := exec.LookPath(rt.bin)
	if err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(bin, rt.bin), fmt.Sprintf("#!/bin/sh\ncase \"$*\" in\n*label=*) ;;\nps*) if rm '%s' 2>/dev/null; then echo 'injected: cannot connect' >&2; exit 125; fi ;;\nesac\nexec '%s' \"$@\"\n", unreadable, path))
	if err := os.Chmod(filepath.Join(bin, rt.bin), 0o700); err != nil { //nolint:gosec // a script this test runs
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	repoDir := t.TempDir()
	subnets := func(first, other string) {
		write(t, filepath.Join(repoDir, "late.yaml"), lateConfig(rt.digest, first, other))
	}
	subnets("10.94.1.0/24", "10.94.2.0/24")
	gitInit(t, repoDir)

	cfg := rt.cfg
	cfg.Host = lateHost
	cfg.Repository.Name, cfg.Repository.URL, cfg.Repository.Revision = "infra", repoDir, "main"
	hook := &beforeChange{do: map[string]func(){}}
	engine, err := reconciler.NewEngine(cfg, slog.New(hook))
	if err != nil {
		t.Fatal(err)
	}

	detach := func() { _ = exec.Command(rt.bin, "rm", "--force", lateStray).Run() }
	t.Cleanup(detach) // runs before the caller's cleanup, which removes the networks
	attachTo := func(network string) {
		hook.do[network] = func() { runCmd(t, rt.bin, "run", "--detach", "--name", lateStray, "--network", network, rt.digest) }
	}
	// pass runs one pass and checks what it applied, and that it failed with every one of wantErr, or not at all.
	pass := func(what, applied string, wantErr ...string) {
		t.Helper()
		res, err := engine.Reconcile(ctx, reconciler.Options{})
		if len(hook.do) > 0 {
			t.Fatalf("%s: podcd did not log the network change this test waits for: %v", what, err)
		}
		if got := appliedSummary(res); got != applied {
			t.Fatalf("%s: want %q applied, got %q, error: %v", what, applied, got, err)
		}
		if len(wantErr) == 0 && err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		for _, want := range wantErr {
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("%s: want an error with %q, got %v", what, want, err)
			}
		}
	}
	held := func(network, why string) string {
		return fmt.Sprintf("network %q is held: %s, but container %q is attached and podcd does not manage it; remove it from the network to continue", network, why, lateStray)
	}
	const recreated = "update network " + lateFirst + ", restart " + lateOne + ", restart " + lateTwo

	pass("first pass", "create network "+lateFirst+", create network "+lateOther+", create "+lateOne+", create "+lateTwo)

	// 1. A container attaches right before a recreate: podcd stops nothing and writes nothing.
	before, unit := rt.containers(t, lateOne)+rt.containers(t, lateTwo), rt.unit(t, lateFirst)
	untouched := func(what string) {
		t.Helper()
		if got := rt.containers(t, lateOne) + rt.containers(t, lateTwo); got != before {
			t.Fatalf("%s: want the containers left running, had\n%s\ngot\n%s", what, before, got)
		}
		if rt.unit(t, lateFirst) != unit {
			t.Fatalf("%s: want the unit unchanged, got\n%s", what, rt.unit(t, lateFirst))
		}
	}
	subnets("10.94.3.0/24", "10.94.2.0/24")
	gitCommit(t, repoDir, "move the first network")
	attachTo(lateFirst)
	pass("attached before the recreate", "", held(lateFirst, "it must be recreated"))
	untouched("attached before the recreate")
	pass("still attached", "", held(lateFirst, "it must be recreated"))
	untouched("still attached")

	// 2. It leaves: the next pass recreates the network.
	detach()
	pass("detached", recreated)
	if got := rt.subnetOf(t, lateFirst); got != "10.94.3.0/24" {
		t.Fatalf("detached: want the new subnet, got %s", got)
	}

	// podman: the network exists and its service is down, with podcd's containers and a foreign one on it. podcd starts
	// the service. The network and every container on it are the same after.
	if rt.deactivate != nil {
		runCmd(t, rt.bin, "run", "--detach", "--name", lateStray, "--network", lateFirst, rt.digest)
		state := func() string {
			return runCmdOut(t, rt.bin, "network", "inspect", lateFirst, "--format", "{{.ID}} {{.Created}}") +
				runCmdOut(t, rt.bin, "inspect", lateStray, "--format", "{{.Id}} {{.State.StartedAt}} running={{.State.Running}} {{json .NetworkSettings.Networks}}")
		}
		before, unit = rt.containers(t, lateOne)+rt.containers(t, lateTwo), rt.unit(t, lateFirst)
		network := state()
		rt.deactivate(lateFirst)
		untouched("service down")
		pass("service down", "restart network "+lateFirst)
		untouched("service started")
		if got := state(); got != network {
			t.Fatalf("service started: want the network and the foreign container unchanged, had\n%s\ngot\n%s", network, got)
		}
		if out := strings.TrimSpace(runCmdOut(t, "systemctl", "--user", "is-active", renderer.NetworkServiceName(lateFirst))); out != "active" {
			t.Fatalf("service started: want it active, is %q", out)
		}
		pass("service up", "")
		detach()

		// The network is gone, removed by hand with what ran on it, and its service still counts as started. podcd
		// creates it again and brings its applications back.
		runCmd(t, rt.bin, "network", "rm", "--force", lateFirst)
		res, err := engine.Reconcile(ctx, reconciler.Options{})
		if !strings.Contains(appliedSummary(res), "restart network "+lateFirst) || !rt.networkExists(lateFirst) {
			t.Fatalf("network gone: want it created again, got %q, error: %v", appliedSummary(res), err)
		}
		// systemd may still be stopping the applications' units while the first pass runs.
		for range 5 {
			if res, err = engine.Reconcile(ctx, reconciler.Options{}); err == nil && len(res.Applied) == 0 {
				break
			}
			time.Sleep(2 * time.Second)
		}
		if got := rt.containers(t, lateOne) + rt.containers(t, lateTwo); err != nil || strings.Contains(got, "running=false") {
			t.Fatalf("network gone: want both applications running again, got error %v\n%s", err, got)
		}
	}

	// 3. podcd cannot read the host right before a recreate: the same, and the next pass goes on.
	before, unit = rt.containers(t, lateOne)+rt.containers(t, lateTwo), rt.unit(t, lateFirst)
	subnets("10.94.4.0/24", "10.94.2.0/24")
	gitCommit(t, repoDir, "move the first network again")
	hook.do[lateFirst] = func() { write(t, unreadable, "") }
	pass("unreadable host", "", fmt.Sprintf("network %q is held: it must be recreated, but podcd could not verify which containers are attached to it (listing the containers on each network: ", lateFirst), "injected: cannot connect", "podcd tries again on the next pass")
	untouched("unreadable host")
	pass("readable host", recreated)

	// 4. Both networks change and the second is held late: the first recreate already stopped lateTwo, so podcd
	//    restarts it once, on the second network as it is.
	subnets("10.94.5.0/24", "10.94.6.0/24")
	gitCommit(t, repoDir, "move both networks")
	unit = rt.unit(t, lateOther)
	attachTo(lateOther)
	pass("second network held", recreated, held(lateOther, "it must be recreated"))
	if first, other := rt.subnetOf(t, lateFirst), rt.subnetOf(t, lateOther); first != "10.94.5.0/24" || other != "10.94.2.0/24" || rt.unit(t, lateOther) != unit {
		t.Fatalf("second network held: want only the first one moved, got %s and %s", first, other)
	}
	if got := rt.containers(t, lateOne) + rt.containers(t, lateTwo); strings.Contains(got, "running=false") {
		t.Fatalf("second network held: want both applications running, got\n%s", got)
	}
	detach()
	pass("second network free", "update network "+lateOther+", restart "+lateTwo)

	// 5. A container attaches right before the removal of a network Git dropped: the network and its unit stay.
	write(t, filepath.Join(repoDir, "late.yaml"), fmt.Sprintf("apiVersion: gitops.podcd.io/v1\nkind: Host\nmetadata:\n  name: %s\nspec: {}\n", lateHost))
	gitCommit(t, repoDir, "drop everything")
	unit = rt.unit(t, lateFirst)
	attachTo(lateFirst)
	pass("attached before the removal", "delete "+lateOne+", delete "+lateTwo+", delete network "+lateOther, held(lateFirst, "Git dropped it"))
	if !rt.networkExists(lateFirst) || rt.unit(t, lateFirst) != unit || rt.networkExists(lateOther) {
		t.Fatal("attached before the removal: want the first network and its unit kept, and the other one removed")
	}
	detach()
	pass("removal goes on", "delete network "+lateFirst)
	if _, err := os.Stat(filepath.Join(rt.unitDir, renderer.NetworkFileName(lateFirst))); !os.IsNotExist(err) || rt.networkExists(lateFirst) {
		t.Fatalf("removal goes on: want the network and its unit gone, got %v", err)
	}
}

func lateConfig(digest, first, other string) string {
	var b strings.Builder
	for _, n := range [][2]string{{lateFirst, first}, {lateOther, other}} {
		fmt.Fprintf(&b, "apiVersion: gitops.podcd.io/v1\nkind: Network\nmetadata:\n  name: %s\nspec:\n  subnet: %s\n---\n", n[0], n[1])
	}
	for _, p := range [][2]string{{lateOne, lateFirst}, {lateTwo, lateFirst + "," + lateOther}} {
		fmt.Fprintf(&b, `apiVersion: v1
kind: Pod
metadata:
  name: %s
  annotations:
    io.podcd.networks: %q
spec:
  restartPolicy: Always
  containers:
    - name: web
      image: %s
---
`, p[0], p[1], digest)
	}
	fmt.Fprintf(&b, "apiVersion: gitops.podcd.io/v1\nkind: Host\nmetadata:\n  name: %s\nspec:\n  applications: [%s, %s]\n", lateHost, lateOne, lateTwo)
	return b.String()
}
