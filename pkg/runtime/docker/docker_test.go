package docker

// These tests drive the runtime with recorded docker output instead of a
// daemon, through the exec seam, the same way the podman tests do.

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/podcd/podcd/internal/atomicfile"
	"github.com/podcd/podcd/internal/subprocess"
	"github.com/podcd/podcd/pkg/model"
	"github.com/podcd/podcd/pkg/renderer"
	"github.com/podcd/podcd/pkg/runtime"
)

type call struct {
	bin  string
	args string
}

type fake struct {
	calls   []call
	respond func(bin string, args []string) (string, error)
}

func (f *fake) run(_ context.Context, c subprocess.Command) (string, error) {
	f.calls = append(f.calls, call{c.Bin, strings.Join(c.Args, " ")})
	if f.respond == nil {
		return "", nil
	}
	return f.respond(c.Bin, c.Args)
}

func (f *fake) has(argSub string) bool {
	for _, c := range f.calls {
		if strings.Contains(c.args, argSub) {
			return true
		}
	}
	return false
}

func newRuntime(t *testing.T, respond func(bin string, args []string) (string, error)) (*Runtime, *fake) {
	t.Helper()
	f := &fake{respond: respond}
	r := New(Options{UnitDir: filepath.Join(t.TempDir(), "docker"), KubeDir: filepath.Join(t.TempDir(), "kube"), PauseImage: "pause:1"})
	if err := os.MkdirAll(r.unitDir, 0o755); err != nil {
		t.Fatal(err)
	}
	r.exec = f.run
	r.settle = 0
	return r, f
}

// psJSON is `docker ps --all --no-trunc --filter label=io.podcd.managed=true
// --format {{json .}}`: one object per line, labels as one string, no exit
// code or restart count of its own.
const psJSON = `{"ID":"daaef2fa2c13aaaa","Names":"web-infra","Image":"pause:1","State":"running","Status":"Up 22 seconds","Labels":"io.podcd.app=web,io.podcd.infra=true,io.podcd.managed=true"}
{"ID":"88f54f1c0dc1bbbb","Names":"web-nginx","Image":"docker.io/library/nginx:alpine","State":"running","Status":"Up 22 seconds (health: starting)","Labels":"io.podcd.app=web,io.podcd.managed=true"}
{"ID":"05be03bb1c1bcccc","Names":"web-seed","Image":"docker.io/library/busybox:1.36","State":"exited","Status":"Exited (0) 25 seconds ago","Labels":"io.podcd.app=web,io.podcd.managed=true"}
{"ID":"73b46a5f1513dddd","Names":"job-run","Image":"docker.io/library/busybox:1.36","State":"exited","Status":"Exited (1) 16 minutes ago","Labels":"io.podcd.app=job,io.podcd.managed=true"}
{"ID":"eeeeeeeeeeeeeeee","Names":"stray","Image":"x","State":"running","Status":"Up","Labels":"io.podcd.managed=true"}
`

func TestListContainersReadsDockerPsLines(t *testing.T) {
	r, f := newRuntime(t, func(string, []string) (string, error) { return psJSON, nil })
	got, err := r.listContainers(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if !f.has("ps --all --no-trunc --filter label=io.podcd.managed=true") || f.has("label=io.podcd.app=") {
		t.Fatalf("an unscoped listing filters on the managed label only: %+v", f.calls)
	}
	if _, ok := got[""]; ok || len(got) != 2 {
		t.Fatalf("want web and job only, got %v", got)
	}
	web := got["web"]
	if len(web) != 3 || web[0].name != "web-infra" || web[1].name != "web-nginx" || web[2].name != "web-seed" {
		t.Fatalf("containers sorted by name: %+v", web)
	}
	if !web[0].infra || web[1].infra {
		t.Fatalf("infra is flagged by label: %+v", web)
	}
	if web[1].id != "88f54f1c0dc1" || web[1].health != "starting" || web[1].state != "running" {
		t.Fatalf("nginx misread: %+v", web[1])
	}
	if web[2].exitCode != 0 || got["job"][0].exitCode != 1 {
		t.Fatalf("exit codes come from the status column: %+v %+v", web[2], got["job"][0])
	}
}

func TestInspectReadsRecordsAndContainersTogether(t *testing.T) {
	r, f := newRuntime(t, nil)
	writeRecord(t, r, app("web"), true)
	writeRecord(t, r, app("db"), false) // manifest edited on disk, no containers
	if err := os.WriteFile(filepath.Join(r.unitDir, "podcd-foreign.kube"), []byte("[Kube]\nYaml=/x.yaml\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	f.respond = func(_ string, args []string) (string, error) {
		switch args[0] {
		case "ps":
			return psJSON, nil
		case "network":
			return `{"Name":"bridge","Labels":""}` + "\n" + `{"Name":"backend","Labels":"io.podcd.managed=true,io.podcd.network=backend"}` + "\n", nil
		}
		return "", nil
	}
	st, err := r.Inspect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(st.Names(), ","); got != "db,foreign,job,web" {
		t.Fatalf("apps: %s", got)
	}
	web := st.Apps["web"]
	if !web.Managed || web.UnitState != model.UnitActive || web.ContainerImage != "docker.io/library/nginx:alpine" || len(web.Containers) != 2 {
		t.Fatalf("web: %+v", web)
	}
	if strings.HasPrefix(web.UnitFileHash, "manifest-drift:") {
		t.Fatal("web's manifest matches its record")
	}
	db := st.Apps["db"]
	if db.UnitState != model.UnitInactive || !strings.HasPrefix(db.UnitFileHash, "manifest-drift:") {
		t.Fatalf("db has a record, no containers, and an edited manifest: %+v", db)
	}
	if st.Apps["foreign"].Managed {
		t.Fatal("a record without podcd's header is not ours")
	}
	job := st.Apps["job"]
	if job.Managed || !job.Unverified() || job.UnitState != model.UnitInactive || job.SubState != "exited" {
		t.Fatalf("job has containers but no record: labels establish no ownership: %+v", job)
	}
	if want := "ownership not verified: no podcd unit file of this configuration mentions it, only containers job-run of project podcd-job (they may belong to another podcd configuration. Find the one that owns them before you remove anything)"; job.WhyNotVerified() != want {
		t.Fatalf("want %q, got %q", want, job.WhyNotVerified())
	}
	if n, ok := st.Networks["backend"]; ok {
		t.Fatalf("a labelled network without a record here is not this config's: %+v", n)
	}
	if _, ok := st.Networks["bridge"]; ok {
		t.Fatal("docker's own network is not ours")
	}
}

func TestApplyWritesTheProjectAndBringsItUp(t *testing.T) {
	r, f := newRuntime(t, nil)
	a := app("web")
	if err := r.Apply(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	unit := filepath.Join(r.unitDir, "podcd-web.kube")
	if _, err := os.Stat(unit); err != nil {
		t.Fatalf("the record is written: %v", err)
	}
	compose := r.composePath("web")
	info, err := os.Stat(compose)
	if err != nil {
		t.Fatalf("the compose file is written: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("the compose file can hold secrets: mode %o", info.Mode().Perm())
	}
	data, _ := os.ReadFile(compose)
	if !strings.Contains(string(data), "container_name: web-nginx") {
		t.Fatalf("unexpected compose file:\n%s", data)
	}
	want := []string{
		"image inspect --format {{.Id}} pause:1",
		"image inspect --format {{.Id}} docker.io/library/nginx:alpine",
		"compose --project-name podcd-web --file " + compose + " up --detach --force-recreate --remove-orphans --quiet-pull",
	}
	if got := callArgs(f); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("calls:\n%s", strings.Join(got, "\n"))
	}
}

// psWebRunning is web's workload container up, as docker ps tells it.
const psWebRunning = `{"ID":"88f54f1c0dc1bbbb","Names":"web-nginx","Image":"docker.io/library/nginx:alpine","State":"running","Status":"Up 2 seconds","Labels":"io.podcd.app=web,io.podcd.managed=true"}` + "\n"

func callArgs(f *fake) []string {
	var out []string
	for _, c := range f.calls {
		out = append(out, c.args)
	}
	return out
}

// appImage is app with another image, as an update would bring.
func appImage(name, image string) model.Application {
	a := app(name)
	a.Image = image
	a.SetManifest([]byte(strings.ReplaceAll(string(a.Manifest), "docker.io/library/nginx:alpine", image)))
	return a
}

// withPullPolicy sets imagePullPolicy on the application's container.
func withPullPolicy(a model.Application, policy string) model.Application {
	a.SetManifest([]byte(strings.Replace(string(a.Manifest), "    image: "+a.Image+"\n", "    image: "+a.Image+"\n    imagePullPolicy: "+policy+"\n", 1)))
	return a
}

// fileIs fails the test unless path holds want.
func fileIs(t *testing.T, path string, want []byte) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil || string(got) != string(want) {
		t.Fatalf("%s: got %q (%v), want %q", path, got, err, want)
	}
}

// A failed up puts the old record and manifest back and brings the old project up again.
func TestApplyFailurePutsThePreviousVersionBack(t *testing.T) {
	old, next := app("web"), appImage("web", "docker.io/library/nginx:2")
	for _, tc := range []struct {
		name     string
		failOld  bool
		ps       string
		wantText string
	}{
		{"old version comes back", false, psWebRunning, "\nthe previous version runs again"},
		{"old version fails too", true, psWebRunning, "\nrestoring the previous version: starting podcd-web: old broken"},
		{"old version exits after its start", false, strings.Replace(psWebRunning, `"State":"running"`, `"State":"exited"`, 1),
			"\nrestoring the previous version: web-nginx is exited after its start"},
		{"old version has no container", false, "", "\nrestoring the previous version: no container runs after its start"},
		{"containers cannot be listed", false, "fail", "\nrestoring the previous version: listing containers: daemon gone"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, f := newRuntime(t, nil)
			writeRecord(t, r, old, true)
			u, err := r.rend.Render(old)
			if err != nil {
				t.Fatal(err)
			}
			var played []string
			f.respond = func(_ string, args []string) (string, error) {
				if args[0] == "ps" && tc.ps == "fail" {
					return "", errors.New("daemon gone")
				}
				if args[0] == "ps" {
					return tc.ps, nil
				}
				if !slices.Contains(args, "up") {
					return "", nil
				}
				compose, _ := os.ReadFile(r.composePath("web"))
				played = append(played, string(compose))
				switch {
				case strings.Contains(string(compose), "nginx:2"):
					return "", errors.New("new broken")
				case tc.failOld:
					return "", errors.New("old broken")
				}
				return "", nil
			}
			err = r.Apply(context.Background(), next)
			if err == nil || !strings.Contains(err.Error(), "new broken") || !strings.HasSuffix(err.Error(), tc.wantText) {
				t.Fatalf("want the new version's error, then %q; got %v", tc.wantText, err)
			}
			// The engine counts only a rollback that brought the old version back.
			if errors.Is(err, runtime.ErrRolledBack) != (tc.name == "old version comes back") {
				t.Fatalf("errors.Is(err, runtime.ErrRolledBack) = %v: %v", errors.Is(err, runtime.ErrRolledBack), err)
			}
			fileIs(t, u.Path, u.Content)
			fileIs(t, u.ManifestPath, u.Manifest)
			if len(played) != 2 || !strings.Contains(played[1], "image: docker.io/library/nginx:alpine") {
				t.Fatalf("want the new project up, then the old one: %q", played)
			}
		})
	}
}

// A manifest without its record is no previous version: a removal, or a first install, cut short between the
// two files. Nor is an empty manifest. The failed apply leaves its own files, as a first install does, and says the
// application is down.
func TestApplyWithoutAnOldRecordPutsNothingBack(t *testing.T) {
	for _, broken := range []string{"record gone", "manifest empty"} {
		next := appImage("web", "docker.io/library/nginx:2")
		r, f := newRuntime(t, func(_ string, args []string) (string, error) {
			if slices.Contains(args, "up") {
				return "", errors.New("new broken")
			}
			return "", nil
		})
		writeRecord(t, r, app("web"), true)
		u, err := r.rend.Render(next)
		if err != nil {
			t.Fatal(err)
		}
		if broken == "record gone" {
			err = os.Remove(u.Path)
		} else {
			err = os.WriteFile(u.ManifestPath, nil, 0o600)
		}
		if err != nil {
			t.Fatal(err)
		}
		err = r.Apply(context.Background(), next)
		if err == nil || !strings.HasSuffix(err.Error(), "\nrestoring the previous version: no runnable version on disk, so web is down") ||
			errors.Is(err, runtime.ErrRolledBack) {
			t.Fatalf("%s: want the new version's error and web down, no rollback, got %v", broken, err)
		}
		if n := strings.Count(strings.Join(callArgs(f), "\n"), " up "); n != 1 {
			t.Fatalf("%s: nothing old is brought up: %d ups in %+v", broken, n, f.calls)
		}
		fileIs(t, u.Path, u.Content)
		fileIs(t, u.ManifestPath, u.Manifest)
	}
}

// failWrites makes the runtime's staged writes fail where fail says so; step is "stage" or "commit".
func failWrites(r *Runtime, fail func(step, path string, data []byte) bool) {
	type staged struct {
		path string
		data []byte
	}
	seen := map[*atomicfile.Staged]staged{}
	r.stage = func(path string, data []byte, mode os.FileMode) (*atomicfile.Staged, error) {
		if fail("stage", path, data) {
			return nil, errors.New("no space left on device")
		}
		s, err := atomicfile.Stage(path, data, mode)
		seen[s] = staged{path, data}
		return s, err
	}
	r.commit = func(s *atomicfile.Staged) error {
		if fail("commit", seen[s].path, seen[s].data) {
			return errors.New("rename: input/output error")
		}
		return s.Commit()
	}
}

// A manifest that cannot be put in place changes nothing; a record that cannot follow it puts the old pair back.
func TestApplyCommitFailures(t *testing.T) {
	next := appImage("web", "docker.io/library/nginx:2")
	for _, tc := range []struct{ name, fails, want string }{
		{"manifest", ".yaml", "writing manifest for web: rename: input/output error"},
		{"record", ".kube", "writing unit for web: rename: input/output error\nthe previous version runs again"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, f := newRuntime(t, func(_ string, args []string) (string, error) {
				if args[0] == "ps" {
					return psWebRunning, nil
				}
				return "", nil
			})
			writeRecord(t, r, app("web"), true)
			u, err := r.rend.Render(app("web"))
			if err != nil {
				t.Fatal(err)
			}
			failed := false // the new file's commit only; the rollback's own succeeds
			failWrites(r, func(step, path string, _ []byte) bool {
				if failed || step != "commit" || !strings.HasSuffix(path, tc.fails) {
					return false
				}
				failed = true
				return true
			})
			if err := r.Apply(context.Background(), next); err == nil || err.Error() != tc.want {
				t.Fatalf("want %q, got %v", tc.want, err)
			}
			fileIs(t, u.Path, u.Content)
			fileIs(t, u.ManifestPath, u.Manifest)
			if tc.name == "manifest" && f.has("compose") {
				t.Fatalf("nothing changed, nothing is brought up: %+v", f.calls)
			}
		})
	}
}

// What fails before the first file is put in place leaves the old version alone: no up, files as they were.
func TestApplyFailsBeforeTouchingTheOldVersion(t *testing.T) {
	refused := appImage("web", "docker.io/library/nginx:2")
	refused.SetManifest([]byte(strings.Replace(string(refused.Manifest), "metadata:\n", "metadata:\n  annotations:\n    io.podcd.userns: auto\n", 1)))
	for _, tc := range []struct {
		name, want string
		app        model.Application
		respond    func(string, []string) (string, error)
	}{
		{"pull fails", "pulling docker.io/library/nginx:2 for web: no such image", appImage("web", "docker.io/library/nginx:2"),
			func(_ string, args []string) (string, error) {
				if slices.Contains(args, "docker.io/library/nginx:2") {
					return "", errors.New("no such image")
				}
				return "", nil
			}},
		{"manifest refused", "needs podman", refused, nil},
		{"always image pull fails", "pulling docker.io/library/nginx:2 for web: registry down", withPullPolicy(appImage("web", "docker.io/library/nginx:2"), "Always"),
			func(_ string, args []string) (string, error) {
				if args[0] == "pull" {
					return "", errors.New("registry down")
				}
				return "", nil // present here
			}},
		{"never image missing", "docker.io/library/nginx:2 for web is not on this host and its imagePullPolicy is Never", withPullPolicy(appImage("web", "docker.io/library/nginx:2"), "Never"),
			func(_ string, args []string) (string, error) {
				if args[0] == "image" && slices.Contains(args, "docker.io/library/nginx:2") {
					return "", errors.New("no such image")
				}
				return "", nil // a pull would work
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, f := newRuntime(t, tc.respond)
			writeRecord(t, r, app("web"), true)
			u, err := r.rend.Render(app("web"))
			if err != nil {
				t.Fatal(err)
			}
			err = r.Apply(context.Background(), tc.app)
			if err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "previous version") {
				t.Fatalf("want %q and nothing put back, got %v", tc.want, err)
			}
			if f.has("compose") || tc.name == "never image missing" && f.has("pull") {
				t.Fatalf("nothing is pulled, brought up or down: %+v", f.calls)
			}
			fileIs(t, u.Path, u.Content)
			fileIs(t, u.ManifestPath, u.Manifest)
		})
	}
}

func TestApplyFailureCarriesTheLogs(t *testing.T) {
	r, _ := newRuntime(t, func(_ string, args []string) (string, error) {
		switch {
		case args[len(args)-1] == "15":
			return "web-seed  | boom\n", nil
		case slices.Contains(args, "up"):
			return "", errors.New("dependency failed to start")
		}
		return "", nil
	})
	err := r.Apply(context.Background(), app("web"))
	if err == nil || !strings.Contains(err.Error(), "dependency failed") || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("want the compose error and the log tail, got %v", err)
	}
	if strings.Contains(err.Error(), "previous version") {
		t.Fatalf("a first install has no previous version: %v", err)
	}
}

func TestRestartReplaysFromTheManifestOnDisk(t *testing.T) {
	r, f := newRuntime(t, nil)
	writeRecord(t, r, app("web"), true)
	if err := r.Restart(context.Background(), "web"); err != nil {
		t.Fatal(err)
	}
	if !f.has("up --detach --force-recreate") {
		t.Fatalf("restart replays the project: %+v", f.calls)
	}
	if _, err := os.Stat(r.composePath("web")); err != nil {
		t.Fatal("restart rebuilds the compose file")
	}
	if err := r.Restart(context.Background(), "nothing"); err == nil {
		t.Fatal("an application with no manifest cannot be restarted")
	}
}

func TestRemoveTakesDownAndForgets(t *testing.T) {
	r, f := newRuntime(t, func(_ string, args []string) (string, error) {
		if args[0] == "ps" {
			return `{"ID":"abc","Names":"web-nginx","State":"exited","Status":"Exited (0) 1s ago","Labels":"io.podcd.app=web,io.podcd.managed=true"}` + "\n", nil
		}
		return "", nil
	})
	writeRecord(t, r, app("web"), true)
	if err := r.Apply(context.Background(), app("web")); err != nil {
		t.Fatal(err)
	}
	if err := r.Remove(context.Background(), "web"); err != nil {
		t.Fatal(err)
	}
	if !f.has("down --remove-orphans") || f.has("--volumes") {
		t.Fatalf("down without volumes: %+v", f.calls)
	}
	if !f.has("rm --force abc") {
		t.Fatalf("leftovers are removed by label: %+v", f.calls)
	}
	for _, p := range []string{filepath.Join(r.unitDir, "podcd-web.kube"), r.rend.ManifestPath("web"), r.projectDir("web")} {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("%s should be gone", p)
		}
	}
}

func TestUnitStateOfACrashLoop(t *testing.T) {
	st, sub := unitStateOf([]containerInfo{{name: "web-main", state: "restarting"}, {name: "web-side", state: "exited"}})
	if st != model.UnitRestarting || sub != "restarting" {
		t.Fatalf("a container the restart policy restarts is crash-looping, not stopped: %q %q", st, sub)
	}
}

func TestHealthVerdicts(t *testing.T) {
	now := time.Now()
	c := func(name, state string, exit int, health string) containerInfo {
		return containerInfo{name: name, state: state, exitCode: exit, health: health}
	}
	for _, tc := range []struct {
		name       string
		containers []containerInfo
		init       []string
		status     model.HealthStatus
		message    string
	}{
		{"nothing", nil, nil, model.HealthUnhealthy, "no containers"},
		{"running", []containerInfo{c("web-nginx", "running", 0, "")}, nil, model.HealthHealthy, "all application containers running"},
		{"init done", []containerInfo{c("web-seed", "exited", 0, ""), c("web-nginx", "running", 0, "")}, []string{"seed"}, model.HealthHealthy, "all application"},
		{"init failed", []containerInfo{c("web-seed", "exited", 1, ""), c("web-nginx", "created", 0, "")}, []string{"seed"}, model.HealthUnhealthy, "init container failed: web-seed exited with code 1"},
		{"init running", []containerInfo{c("web-seed", "running", 0, ""), c("web-nginx", "created", 0, "")}, []string{"seed"}, model.HealthUnknown, "still running: web-seed"},
		{"exited", []containerInfo{c("web-nginx", "exited", 1, "")}, nil, model.HealthUnhealthy, "web-nginx is exited"},
		{"restarting", []containerInfo{c("web-nginx", "restarting", 0, "")}, nil, model.HealthUnhealthy, "web-nginx is restarting"},
		{"unhealthy", []containerInfo{c("web-nginx", "running", 0, "unhealthy")}, nil, model.HealthUnhealthy, "healthcheck failing: web-nginx"},
		{"starting", []containerInfo{c("web-nginx", "running", 0, "starting")}, nil, model.HealthUnknown, "not passed yet: web-nginx"},
	} {
		h := healthForContainers("web", tc.containers, tc.init, now)
		if h.Status != tc.status || !strings.Contains(h.Message, tc.message) {
			t.Errorf("%s: want %s %q, got %s %q", tc.name, tc.status, tc.message, h.Status, h.Message)
		}
	}
}

// A second record naming an application or network marks it, to be refused on its own; the rest still reads.
func TestInspectMarksTwoRecordsForOneName(t *testing.T) {
	r, _ := newRuntime(t, func(_ string, args []string) (string, error) { return "", nil })
	writeRecord(t, r, app("web"), true)
	web, err := r.rend.Render(app("web"))
	if err != nil {
		t.Fatal(err)
	}
	backend, err := r.rend.RenderNetwork(model.Network{Name: "backend"})
	if err != nil {
		t.Fatal(err)
	}
	for path, content := range map[string][]byte{
		filepath.Join(r.unitDir, "podcd-web-old.kube"): web.Content,
		backend.Path: backend.Content,
		filepath.Join(r.unitDir, "podcd-backend-old.network"): backend.Content,
	} {
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	st, err := r.Inspect(context.Background())
	if err != nil || !strings.Contains(st.Apps["web"].Conflict, "two unit files") || !strings.Contains(st.Networks["backend"].Conflict, "two unit files") {
		t.Fatalf("want web and backend marked, got %v %+v %+v", err, st.Apps["web"], st.Networks["backend"])
	}
}

func TestHealthExplainsWithInspect(t *testing.T) {
	r, f := newRuntime(t, func(_ string, args []string) (string, error) {
		switch args[0] {
		case "ps":
			return `{"ID":"abc","Names":"web-nginx","State":"running","Status":"Up 3s (unhealthy)","Labels":"io.podcd.app=web,io.podcd.managed=true"}` + "\n", nil
		case "inspect":
			return `{"Name":"/web-nginx","RestartCount":4,"State":{"Error":"","OOMKilled":false,"Health":{"FailingStreak":3,"Log":[{"ExitCode":1,"Output":"curl: (7) Failed to connect\n"}]}}}` + "\n", nil
		}
		return "", nil
	})
	h, err := r.Health(context.Background(), app("web"))
	if err != nil {
		t.Fatal(err)
	}
	if h.Status != model.HealthUnhealthy || !strings.Contains(h.Message, "web-nginx: restarted 4 times, 3 consecutive check failures, last check: curl: (7) Failed to connect") {
		t.Fatalf("verdict: %+v", h)
	}
	if !f.has("inspect --format {{json .}} web-nginx") {
		t.Fatalf("calls: %+v", f.calls)
	}
}

// docker ps shows a crash-looping container running between two exits; the
// restart count and last start come from inspect. The count is cumulative, so
// an old start with restarts behind it is healthy.
func TestHealthCallsARecentRestartRestarting(t *testing.T) {
	for _, tc := range []struct {
		started time.Time
		status  model.HealthStatus
	}{
		{time.Now().Add(-2 * time.Second), model.HealthUnhealthy},
		{time.Now().Add(-5 * time.Minute), model.HealthHealthy},
	} {
		r, _ := newRuntime(t, func(_ string, args []string) (string, error) {
			switch args[0] {
			case "ps":
				return `{"ID":"abc","Names":"chaos-a-main","State":"running","Status":"Up 1 second","Labels":"io.podcd.app=chaos-a,io.podcd.managed=true"}` + "\n", nil
			case "inspect":
				return `{"Name":"/chaos-a-main","RestartCount":22,"State":{"StartedAt":"` + tc.started.UTC().Format(time.RFC3339Nano) + `"}}` + "\n", nil
			}
			return "", nil
		})
		h, err := r.Health(context.Background(), app("chaos-a"))
		if err != nil {
			t.Fatal(err)
		}
		if h.Status != tc.status || tc.status == model.HealthUnhealthy && !strings.Contains(h.Message, "chaos-a-main is restarting (restarted 22 times)") {
			t.Errorf("started %s ago: %+v", time.Since(tc.started).Round(time.Second), h)
		}
	}
}

// A container removed between docker ps and docker inspect fails the inspect; the others it printed still count.
func TestHealthReadsRestartsOfAnInspectThatFailedForAnother(t *testing.T) {
	r, _ := newRuntime(t, func(_ string, args []string) (string, error) {
		switch args[0] {
		case "ps":
			return `{"ID":"a","Names":"web-gone","State":"running","Status":"Up 1 second","Labels":"io.podcd.app=web,io.podcd.managed=true"}` + "\n" +
				`{"ID":"b","Names":"web-main","State":"running","Status":"Up 1 second","Labels":"io.podcd.app=web,io.podcd.managed=true"}` + "\n", nil
		case "inspect":
			return `{"Name":"/web-main","RestartCount":5,"State":{"StartedAt":"` + time.Now().UTC().Format(time.RFC3339Nano) + `"}}` + "\n",
				errors.New("docker inspect: Error: No such object: web-gone")
		}
		return "", nil
	})
	h, err := r.Health(context.Background(), app("web"))
	if err != nil || h.Status != model.HealthUnhealthy || !strings.Contains(h.Message, "web-main is restarting (restarted 5 times)") {
		t.Fatalf("got %v %+v", err, h)
	}
}

// A version that exits on start is running at first: the first verdict waits waitSettle.
func TestWaitHealthyWaitsTheSettleBeforeItsFirstVerdict(t *testing.T) {
	waitSettle, waitRetries = 100*time.Millisecond, 0
	t.Cleanup(func() { waitSettle, waitRetries = 2*time.Second, 15 })

	var start time.Time // set right before the wait: building the runtime takes time too
	r, _ := newRuntime(t, func(_ string, args []string) (string, error) {
		if args[0] != "ps" {
			return "", nil
		}
		if time.Since(start) < 50*time.Millisecond {
			return `{"ID":"abc","Names":"api-web","State":"running","Status":"Up 1 second","Labels":"io.podcd.app=api,io.podcd.managed=true"}` + "\n", nil
		}
		return `{"ID":"abc","Names":"api-web","State":"exited","Status":"Exited (3) 1 second ago","Labels":"io.podcd.app=api,io.podcd.managed=true"}` + "\n", nil
	})
	start = time.Now()
	if h := r.WaitHealthy(context.Background(), app("api")); h.OK() {
		t.Fatalf("a version that exits on start must not read healthy: %+v", h)
	}
}

// An app container that crashes until a sidecar is ready restarts early in the wait, then runs: the wait
// lasts until its restart window ends, so it reads healthy. A crash loop's window keeps moving: the wait
// still ends, unhealthy, one window past its retries at most.
func TestWaitHealthyWaitsOutAnEarlyRestartButNotACrashLoop(t *testing.T) {
	waitSettle, waitInterval, waitRetries, restartWindow = 0, 20*time.Millisecond, 2, 500*time.Millisecond
	t.Cleanup(func() {
		waitSettle, waitInterval, waitRetries, restartWindow = 2*time.Second, 2*time.Second, 15, 30*time.Second
	})
	runtimeStartedAt := func(started func() time.Time) *Runtime {
		r, _ := newRuntime(t, func(_ string, args []string) (string, error) {
			switch args[0] {
			case "ps":
				return `{"ID":"abc","Names":"api-web","State":"running","Status":"Up 1 second","Labels":"io.podcd.app=api,io.podcd.managed=true"}` + "\n", nil
			case "inspect":
				return `{"Name":"/api-web","RestartCount":3,"State":{"StartedAt":"` + started().UTC().Format(time.RFC3339Nano) + `"}}` + "\n", nil
			}
			return "", nil
		})
		return r
	}
	settled := time.Now()
	if h := runtimeStartedAt(func() time.Time { return settled }).WaitHealthy(context.Background(), app("api")); !h.OK() {
		t.Fatalf("restarts before the sidecar was ready must not fail the wait: %+v", h)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if h := runtimeStartedAt(time.Now).WaitHealthy(ctx, app("api")); h.Status != model.HealthUnhealthy || !strings.Contains(h.Message, "is restarting") {
		t.Fatalf("a crash loop must end the wait unhealthy: %+v", h)
	}
}

func TestApplyNetworkCreatesAdoptsAndRecreates(t *testing.T) {
	var have bool
	r, f := newRuntime(t, func(_ string, args []string) (string, error) {
		switch {
		case args[0] == "network" && args[1] == "ls":
			if have {
				return `{"Name":"backend","Labels":"io.podcd.managed=true,io.podcd.network=backend"}` + "\n", nil
			}
			return "", nil
		case args[0] == "ps" && args[1] == "--quiet":
			return "c1\nc2\n", nil
		}
		return "", nil
	})
	net := model.Network{Name: "backend", Subnet: "10.9.0.0/24", Options: map[string]string{"mtu": "1400"}}

	// No record, no network: created.
	if err := r.ApplyNetwork(context.Background(), net); err != nil {
		t.Fatal(err)
	}
	if !f.has("network create --label io.podcd.managed=true --label io.podcd.network=backend --subnet 10.9.0.0/24 --opt mtu=1400 backend") {
		t.Fatalf("create: %+v", f.calls)
	}

	// Record present, network present, definition changed: recreated after
	// stopping what is on it.
	have = true
	f.calls = nil
	net.Subnet = "10.10.0.0/24"
	if err := r.ApplyNetwork(context.Background(), net); err != nil {
		t.Fatal(err)
	}
	args := make([]string, 0, len(f.calls))
	for _, c := range f.calls {
		args = append(args, c.args)
	}
	joined := strings.Join(args, "\n")
	if !strings.Contains(joined, "ps --quiet --filter network=backend") || !strings.Contains(joined, "stop c1 c2") ||
		strings.Index(joined, "network rm backend") > strings.Index(joined, "network create") {
		t.Fatalf("recreate order: %s", joined)
	}

	// No record but the network exists: adopted, not touched.
	r2, f2 := newRuntime(t, func(_ string, args []string) (string, error) {
		if args[0] == "network" && args[1] == "ls" {
			return `{"Name":"backend","Labels":""}` + "\n", nil
		}
		return "", nil
	})
	if err := r2.ApplyNetwork(context.Background(), net); err != nil {
		t.Fatal(err)
	}
	if f2.has("network create") || f2.has("network rm") {
		t.Fatalf("an existing network is adopted: %+v", f2.calls)
	}

	if err := r.ApplyNetwork(context.Background(), model.Network{Name: "x", DisableDNS: true}); err == nil {
		t.Fatal("podman-only DNS options are refused")
	}
}

func TestRemoveNetworkTolerantOfMissing(t *testing.T) {
	r, _ := newRuntime(t, func(_ string, args []string) (string, error) {
		if args[0] == "ps" || args[1] == "ls" {
			return "", nil
		}
		return "", errors.New("Error response from daemon: No such network: backend")
	})
	writeNetworkRecord(t, r, "backend")
	if err := r.RemoveNetwork(context.Background(), "backend"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(r.unitDir, "podcd-backend.network")); !os.IsNotExist(err) {
		t.Fatal("the record should be gone")
	}
	r2, _ := newRuntime(t, func(_ string, args []string) (string, error) {
		if args[1] == "ls" {
			return `{"Name":"backend","Labels":"io.podcd.network=backend"}` + "\n", nil
		}
		if args[0] == "ps" {
			return "", nil
		}
		return "", errors.New("network backend has active endpoints")
	})
	if err := r2.RemoveNetwork(context.Background(), "backend"); err == nil || !strings.Contains(err.Error(), "active endpoints") {
		t.Fatal("a network in use is not forced")
	}
	r3, f3 := newRuntime(t, func(_ string, args []string) (string, error) {
		if args[1] == "ls" {
			return `{"Name":"backend","Labels":""}` + "\n", nil
		}
		return "", nil
	})
	if err := r3.RemoveNetwork(context.Background(), "backend"); err != nil || f3.has("network rm") {
		t.Fatalf("an adopted network is left alone: %v %+v", err, f3.calls)
	}
}

func TestLogsUsesCompose(t *testing.T) {
	r, f := newRuntime(t, func(string, []string) (string, error) { return "web-nginx | hi\n", nil })
	out, err := r.Logs(context.Background(), "web", 0)
	if err != nil || out != "web-nginx | hi\n" {
		t.Fatalf("%q %v", out, err)
	}
	if !f.has("compose --project-name podcd-web logs --no-color --timestamps --tail 50") {
		t.Fatalf("calls: %+v", f.calls)
	}
}

// --- helpers -----------------------------------------------------------------

func app(name string) model.Application {
	a := model.Application{Name: name, Image: "docker.io/library/nginx:alpine", RestartPolicy: "always"}
	a.SetManifest([]byte("apiVersion: v1\nkind: Pod\nmetadata:\n  name: " + name + "\n  labels:\n    io.podcd.app: " + name +
		"\n    io.podcd.managed: \"true\"\nspec:\n  containers:\n  - name: nginx\n    image: docker.io/library/nginx:alpine\n"))
	return a
}

func writeRecord(t *testing.T, r *Runtime, a model.Application, manifestOK bool) {
	t.Helper()
	u, err := r.rend.Render(a)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(u.ManifestPath), 0o755); err != nil {
		t.Fatal(err)
	}
	manifest := u.Manifest
	if !manifestOK {
		manifest = []byte("# edited by hand\n" + string(manifest))
	}
	if err := os.WriteFile(u.ManifestPath, manifest, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(u.Path, u.Content, 0o644); err != nil {
		t.Fatal(err)
	}
}

func writeNetworkRecord(t *testing.T, r *Runtime, name string) {
	t.Helper()
	u, err := r.rend.RenderNetwork(model.Network{Name: name})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(u.Path, u.Content, 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestPruneImagesRemovesUnusedAndCountsThem(t *testing.T) {
	out := "Deleted Images:\nuntagged: nginx:1\nuntagged: nginx@sha256:aa\ndeleted: sha256:aa\ndeleted: sha256:bb\n\nTotal reclaimed space: 12MB\n"
	r, f := newRuntime(t, func(bin string, args []string) (string, error) { return out, nil })
	n, err := r.PruneImages(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !f.has("image prune --all --force") {
		t.Fatalf("calls: %+v", f.calls)
	}
	if n != 2 {
		t.Fatalf("removed = %d, want 2", n)
	}
}

// Files an apply killed before its rename staged (the manifest's and compose file's with resolved secrets) go
// with the next apply or the removal of the application.
func TestLeftoverStagedFilesAreSwept(t *testing.T) {
	r, _ := newRuntime(t, nil)
	a := app("web")
	u, err := r.rend.Render(a)
	if err != nil {
		t.Fatal(err)
	}
	plant := func() []string {
		var paths []string
		for _, target := range []string{u.Path, u.ManifestPath, r.composePath(a.Name)} {
			if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
				t.Fatal(err)
			}
			p := filepath.Join(filepath.Dir(target), "."+filepath.Base(target)+".tmp12345")
			if err := os.WriteFile(p, []byte("SECRET=1"), 0o600); err != nil {
				t.Fatal(err)
			}
			paths = append(paths, p)
		}
		return paths
	}
	gone := func(when string, paths []string) {
		for _, p := range paths {
			if _, err := os.Stat(p); !os.IsNotExist(err) {
				t.Errorf("%s: %s was left behind", when, p)
			}
		}
	}
	paths := plant()
	if err := r.Apply(context.Background(), a); err != nil {
		t.Fatal(err)
	}
	gone("after an apply", paths)
	paths = plant()
	if err := r.Remove(context.Background(), a.Name); err != nil {
		t.Fatal(err)
	}
	gone("after a removal", paths)
}

// A completed init container is no version that failed to come back.
func TestSettledSkipsInitContainers(t *testing.T) {
	seed := strings.ReplaceAll(strings.ReplaceAll(psWebRunning, "web-nginx", "web-seed"), `"State":"running"`, `"State":"exited"`)
	r, _ := newRuntime(t, func(string, []string) (string, error) { return psWebRunning + seed, nil })
	manifest := strings.Replace(string(app("web").Manifest), "  containers:\n", "  initContainers:\n  - name: seed\n    image: busybox\n  containers:\n", 1)
	if err := r.settled(context.Background(), "web", []byte(manifest)); err != nil {
		t.Fatal(err)
	}
}

// A pullPolicy Never image on this host is used, never pulled.
func TestApplyUsesAPresentNeverImage(t *testing.T) {
	r, f := newRuntime(t, nil)
	if err := r.Apply(context.Background(), withPullPolicy(app("web"), "Never")); err != nil {
		t.Fatal(err)
	}
	if f.has("pull --quiet") || !f.has("up --detach") {
		t.Fatalf("calls: %+v", f.calls)
	}
}

// A failure between the files and compose up, or while putting the old files back.
func TestApplyWriteFailuresAroundTheRollback(t *testing.T) {
	old, next := app("web"), appImage("web", "docker.io/library/nginx:2")
	for _, tc := range []struct {
		name, want string
		ups        int
		fail       func(r *Runtime, u renderer.Unit, path string, data []byte) bool
	}{
		{"compose file", "web: writing compose file: no space left on device\nthe previous version runs again", 1,
			func(r *Runtime, _ renderer.Unit, path string, data []byte) bool {
				return path == r.composePath("web") && strings.Contains(string(data), "nginx:2")
			}},
		{"old record", "\nrestoring the previous version: unit: no space left on device", 1,
			func(_ *Runtime, u renderer.Unit, path string, data []byte) bool {
				return strings.HasSuffix(path, ".kube") && string(data) == string(u.Content)
			}},
		{"old manifest", "\nrestoring the previous version: manifest: no space left on device", 1,
			func(_ *Runtime, u renderer.Unit, path string, data []byte) bool {
				return strings.HasSuffix(path, ".yaml") && string(data) == string(u.Manifest)
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, f := newRuntime(t, func(_ string, args []string) (string, error) {
				if args[0] == "ps" {
					return psWebRunning, nil
				}
				return "", nil
			})
			writeRecord(t, r, old, true)
			u, err := r.rend.Render(old)
			if err != nil {
				t.Fatal(err)
			}
			var played []string
			f.respond = func(_ string, args []string) (string, error) {
				if args[0] == "ps" {
					return psWebRunning, nil
				}
				if slices.Contains(args, "up") {
					compose, _ := os.ReadFile(r.composePath("web"))
					played = append(played, string(compose))
					if strings.Contains(string(compose), "nginx:2") {
						return "", errors.New("new broken")
					}
				}
				return "", nil
			}
			failWrites(r, func(step, path string, data []byte) bool { return step == "stage" && tc.fail(r, u, path, data) })
			err = r.Apply(context.Background(), next)
			if err == nil || !strings.HasSuffix(err.Error(), tc.want) {
				t.Fatalf("want %q, got %v", tc.want, err)
			}
			if len(played) != tc.ups {
				t.Fatalf("want %d up, got %q", tc.ups, played)
			}
		})
	}
}

// A record without podcd's header whose application podcd-labelled containers name is an ownership conflict.
func TestInspectRefusesARecordWithoutHeaderOverLabelledContainers(t *testing.T) {
	r, f := newRuntime(t, nil)
	if err := os.WriteFile(filepath.Join(r.unitDir, "podcd-job.kube"), []byte("[Kube]\nYaml=/x.yaml\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	f.respond = func(_ string, args []string) (string, error) {
		if args[0] == "ps" {
			return psJSON, nil
		}
		return "", nil
	}
	st, err := r.Inspect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if job := st.Apps["job"]; job.Managed || !strings.Contains(job.Conflict, "ownership conflict") {
		t.Fatalf("job: want an ownership conflict, got %+v", job)
	}
}

// Inspect reads the subnets docker gives a recorded network, so a failed recreate is seen as one.
func TestInspectReadsTheSubnetsOfARecordedNetwork(t *testing.T) {
	r, f := newRuntime(t, nil)
	u, err := r.rend.RenderNetwork(model.Network{Name: "backend", Subnet: "10.9.0.0/24"})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(u.Path, u.Content, 0o600); err != nil {
		t.Fatal(err)
	}
	f.respond = func(_ string, args []string) (string, error) {
		switch strings.Join(args[:2], " ") {
		case "network ls":
			return `{"Name":"backend","Labels":"io.podcd.managed=true,io.podcd.network=backend"}` + "\n", nil
		case "network inspect":
			return "backend 10.8.0.0/24\n", nil
		}
		return "", nil
	}
	st, err := r.Inspect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(st.Networks["backend"].Subnets, ","); got != "10.8.0.0/24" {
		t.Fatalf("want the subnet docker has, got %q", got)
	}
}

func TestInspectRecordsTheContainersItDoesNotManageOnANetwork(t *testing.T) {
	r, f := newRuntime(t, nil)
	writeRecord(t, r, app("web"), true)
	writeNetworkRecord(t, r, "front")
	var psErr error
	f.respond = func(_ string, args []string) (string, error) {
		switch {
		case strings.Join(args[:2], " ") == "network ls":
			return `{"Name":"front","Labels":"io.podcd.managed=true,io.podcd.network=front"}` + "\n", nil
		case strings.Join(args, " ") == "ps --all --format {{json .}}":
			return `{"Names":"web-nginx","Networks":"front","Labels":"io.podcd.app=web,io.podcd.managed=true"}
{"Names":"web-infra","Networks":"front","Labels":"io.podcd.app=web,io.podcd.infra=true,io.podcd.managed=true"}
{"Names":"stray","Networks":"bridge,front","Labels":""}
{"Names":"ghost-run","Networks":"front","Labels":"io.podcd.app=ghost,io.podcd.managed=true"}
`, psErr
		}
		return "", nil
	}
	st, err := r.Inspect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(st.Networks["front"].Attached, ","); got != "ghost-run,stray" {
		t.Fatalf("want every container on front but web's own, got %q", got)
	}

	psErr = errors.New("cannot connect to the docker daemon")
	if _, err := r.Inspect(context.Background()); err == nil || !strings.Contains(err.Error(), "listing the containers on each network") {
		t.Fatalf("a failed query fails the inspect, got %v", err)
	}
}

// A container attached since the pass inspected the host, or a daemon podcd cannot read, holds a recreate and a
// removal: nothing is written, stopped or removed. The application's own containers hold nothing.
func TestAContainerAttachedLateHoldsTheNetwork(t *testing.T) {
	const own = `{"Names":"web-nginx","Networks":"front","Labels":"io.podcd.app=web,io.podcd.managed=true"}` + "\n"
	for name, tc := range map[string]struct {
		ps    string
		psErr error
		want  string // "": the network is changed
	}{
		"a container":           {ps: own + `{"Names":"stray","Networks":"bridge,front","Labels":""}`, want: `network "front" is held: container "stray" is attached and podcd does not manage it; remove it from the network to continue`},
		"only podcd's label":    {ps: own + `{"Names":"ghost","Networks":"front","Labels":"io.podcd.app=ghost,io.podcd.managed=true"}`, want: `container "ghost" is attached`},
		"on another network":    {ps: own + `{"Names":"stray","Networks":"bridge","Labels":""}`},
		"a truncated answer":    {ps: own + `{"Names":"stray","Netw`, want: `network "front" is held: podcd could not verify which containers are attached to it (`},
		"docker cannot be read": {psErr: errors.New("cannot connect to the docker daemon"), want: `network "front" is held: podcd could not verify which containers are attached to it (`},
	} {
		for op, change := range map[string]func(*Runtime) error{
			"recreate": func(r *Runtime) error {
				return r.ApplyNetwork(context.Background(), model.Network{Name: "front", Internal: true})
			},
			"removal": func(r *Runtime) error { return r.RemoveNetwork(context.Background(), "front") },
		} {
			t.Run(op+"/"+name, func(t *testing.T) {
				r, f := newRuntime(t, func(_ string, args []string) (string, error) {
					switch joined := strings.Join(args, " "); {
					case strings.HasPrefix(joined, "network ls"):
						return `{"Name":"front","Labels":"io.podcd.managed=true,io.podcd.network=front"}` + "\n", nil
					case joined == "ps --all --format {{json .}}":
						return tc.ps, tc.psErr
					case strings.HasPrefix(joined, "ps --quiet"):
						return "c1\n", nil
					}
					return "", nil
				})
				writeRecord(t, r, app("web"), true)
				writeNetworkRecord(t, r, "front")
				path := filepath.Join(r.unitDir, renderer.NetworkFileName("front"))
				old, _ := os.ReadFile(path)
				err := change(r)
				if tc.want == "" {
					if err != nil || !f.has("stop c1") || !f.has("network rm front") {
						t.Fatalf("want the network changed, got %v, %+v", err, f.calls)
					}
					return
				}
				var held *runtime.NetworkHeldError
				if !errors.As(err, &held) || held.Network != "front" || !strings.Contains(err.Error(), tc.want) || !errors.Is(err, tc.psErr) && tc.psErr != nil {
					t.Fatalf("want %q, got %v", tc.want, err)
				}
				if content, _ := os.ReadFile(path); string(content) != string(old) || f.has("stop ") || f.has("network rm") || f.has("network create") {
					t.Fatalf("want nothing changed, got %+v and record\n%s", f.calls, content)
				}
			})
		}
	}
}

// A network that is Git's already is created if docker lost it, and left alone, with whatever is on it, if not.
func TestStartNetwork(t *testing.T) {
	for listed, create := range map[string]bool{`{"Name":"front","Labels":""}` + "\n": false, "": true} {
		r, f := newRuntime(t, func(_ string, args []string) (string, error) {
			if strings.HasPrefix(strings.Join(args, " "), "network ls") {
				return listed, nil
			}
			return "", nil
		})
		writeNetworkRecord(t, r, "front")
		if err := r.StartNetwork(context.Background(), model.Network{Name: "front"}); err != nil || f.has("network create") != create || f.has("stop ") || f.has("network rm") {
			t.Errorf("docker lists %q: want created %v and nothing stopped, got %+v, %v", listed, create, f.calls, err)
		}
	}
}

// A recreate that fails puts the previous network back from the old record, and says so only when docker lists it:
// the removal refused (the network never left), or the new network refused and the old one created again with its
// recorded settings. One that cannot be created, or that docker does not list after, is reported as lost.
func TestAFailedRecreatePutsThePreviousNetworkBack(t *testing.T) {
	for name, tc := range map[string]struct {
		failRm      bool
		failCreates int  // how many creates fail: 1 is the new network, 2 the old one too
		ghost       bool // the old network's create succeeds, and docker lists no such network after
		lost        bool
	}{
		"removal refused":                    {failRm: true},
		"new one refused, old one back":      {failCreates: 1},
		"new one refused, old one refused":   {failCreates: 2, lost: true},
		"new one refused, old one not there": {failCreates: 1, ghost: true, lost: true},
	} {
		t.Run(name, func(t *testing.T) {
			exists, creates := true, 0
			var created []string
			r, _ := newRuntime(t, func(_ string, args []string) (string, error) {
				switch strings.Join(args[:min(2, len(args))], " ") {
				case "network ls":
					if exists {
						return `{"Name":"backend","Labels":"io.podcd.managed=true,io.podcd.network=backend"}` + "\n", nil
					}
				case "network rm":
					if tc.failRm {
						return "", errors.New("injected: network backend has active endpoints")
					}
					exists = false
				case "network create":
					if creates++; creates <= tc.failCreates {
						return "", errors.New("injected: Pool overlaps with other one on this address space")
					}
					exists, created = !tc.ghost, args
				}
				return "", nil
			})
			path := filepath.Join(r.unitDir, renderer.NetworkFileName("backend"))
			if err := r.ApplyNetwork(context.Background(), model.Network{Name: "backend", Subnet: "10.90.0.0/24", Options: map[string]string{"mtu": "1400"}}); err != nil {
				t.Fatal(err)
			}
			old, _ := os.ReadFile(path)
			exists, creates, created = true, 0, nil

			err := r.ApplyNetwork(context.Background(), model.Network{Name: "backend", Subnet: "10.91.0.0/24", Internal: true})
			if err == nil || errors.Is(err, runtime.ErrNetworkLost) != tc.lost || strings.Contains(err.Error(), "podcd restored the previous network") == tc.lost {
				t.Fatalf("want the recreate to fail, lost %v, got %v", tc.lost, err)
			}
			if content, _ := os.ReadFile(path); len(old) == 0 || string(content) != string(old) {
				t.Fatalf("want the old record back, got\n%s", content)
			}
			if got := strings.Join(created, " "); tc.failCreates == 1 && (!strings.Contains(got, "--subnet 10.90.0.0/24") || !strings.Contains(got, "--opt mtu=1400") || strings.Contains(got, "--internal")) {
				t.Fatalf("want the old network created again with its recorded settings, got %s", got)
			}
		})
	}
}

// A network's settings are read back from its record as Git had them: an option value with spaces, quotes and
// backslashes too. The previous network is created again from them.
func TestARecordedNetworkIsReadBackAsItWasRendered(t *testing.T) {
	r, _ := newRuntime(t, nil)
	want := model.Network{Name: "backend", Driver: "macvlan", Subnet: "10.90.0.0/24", Gateway: "10.90.0.1", IPRange: "10.90.0.128/25", Internal: true, IPv6: true,
		Options: map[string]string{"mtu": "1400", "com.docker.network.bridge.name": `br "one" \two`, "note": `ends with \`, "empty": ""}}
	u, err := r.rend.RenderNetwork(want)
	if err != nil {
		t.Fatal(err)
	}
	got := recordedNetwork("backend", u.Content)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("want %+v\ngot  %+v", want, got)
	}
	if args := strings.Join(createNetworkArgs(got), "|"); !strings.Contains(args, `--opt|com.docker.network.bridge.name=br "one" \two|`) {
		t.Fatalf("want the option passed to docker as Git had it, got %s", args)
	}
}

// A network that cannot be removed keeps its record: it stays podcd's, and the next removal tries again.
func TestRemoveNetworkKeepsTheRecordWhileTheNetworkIsNotGone(t *testing.T) {
	r, _ := newRuntime(t, func(_ string, args []string) (string, error) {
		switch strings.Join(args[:min(2, len(args))], " ") {
		case "network ls":
			return `{"Name":"backend","Labels":"io.podcd.managed=true,io.podcd.network=backend"}` + "\n", nil
		case "network rm":
			return "", errors.New("Error response from daemon: network backend has active endpoints")
		}
		return "", nil
	})
	writeNetworkRecord(t, r, "backend")
	if err := r.RemoveNetwork(context.Background(), "backend"); err == nil {
		t.Fatal("want the removal to fail")
	}
	if _, err := os.Stat(filepath.Join(r.unitDir, renderer.NetworkFileName("backend"))); err != nil {
		t.Fatalf("want the record kept: %v", err)
	}
}
