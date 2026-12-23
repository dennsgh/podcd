package podman

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/podcd/podcd/pkg/model"
	"github.com/podcd/podcd/pkg/renderer"
	"github.com/podcd/podcd/pkg/runtime"
)

// networkLsJSON is `podman network ls --format json` from podman 4.9 with
// podman's default network, one made by hand, and one that carries podcd's labels.
// Fields podcd does not read are omitted; the ones it reads are exact.
const networkLsJSON = `[
 {"name":"podman","id":"2f259bab93aa","driver":"bridge","network_interface":"podman0","subnets":[{"subnet":"10.88.0.0/16","gateway":"10.88.0.1"}],"ipv6_enabled":false,"internal":false,"dns_enabled":false,"ipam_options":{"driver":"host-local"}},
 {"name":"byhand","id":"e564e8ab614d","driver":"bridge","network_interface":"podman2","subnets":[{"subnet":"10.89.1.0/24","gateway":"10.89.1.1"}],"ipv6_enabled":false,"internal":false,"dns_enabled":true,"ipam_options":{"driver":"host-local"}},
 {"name":"orphan","id":"aa11bb22cc33","driver":"bridge","network_interface":"podman3","labels":{"io.podcd.managed":"true","io.podcd.network":"orphan"},"subnets":[{"subnet":"10.89.2.0/24","gateway":"10.89.2.1"}],"ipv6_enabled":false,"internal":false,"dns_enabled":true,"ipam_options":{"driver":"host-local"}}
]`

func writeNetworkUnit(t *testing.T, r *Runtime, n model.Network) renderer.NetworkUnit {
	t.Helper()
	u, err := r.rend.RenderNetwork(n)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(u.Path, u.Content, 0o644); err != nil {
		t.Fatal(err)
	}
	return u
}

func calls(f *fake) []string {
	var got []string
	for _, c := range f.calls {
		got = append(got, c.bin+" "+c.args)
	}
	return got
}

// changes returns the calls that change the host: what podcd reads right before a recreate or a removal is left out.
func changes(f *fake) []string {
	return slices.DeleteFunc(calls(f), func(c string) bool {
		return strings.HasPrefix(c, "podman ps ") || strings.HasPrefix(c, "podman network ls ") || strings.HasPrefix(c, "systemctl --user show ")
	})
}

func TestInspectReadsNetworkUnitsAndPodmanTogether(t *testing.T) {
	r, f := newRuntime(t, nil)
	writeNetworkUnit(t, r, model.Network{Name: "backend", Subnet: "10.90.0.0/24"}) // unit, but podman does not have it
	if err := os.WriteFile(filepath.Join(r.unitDir, "podcd-foreign.network"), []byte("[Network]\nSubnet=10.1.0.0/24\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	f.respond = func(bin string, args []string) (string, error) {
		joined := strings.Join(args, " ")
		switch {
		case bin == "podman" && strings.HasPrefix(joined, "network ls"):
			return networkLsJSON, nil
		case bin == "podman":
			return "[]", nil
		case bin == "systemctl" && strings.Contains(joined, "podcd-backend-network.service"):
			return "Id=podcd-backend-network.service\nActiveState=inactive\nLoadState=loaded\n\n" +
				"Id=podcd-orphan-network.service\nActiveState=inactive\nLoadState=not-found\n", nil
		}
		return "", nil
	}

	st, err := r.Inspect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(st.NetworkNames(), ","); got != "backend,foreign" {
		t.Fatalf("want the managed unit and the foreign unit, and no network that only carries podcd's labels, got %s", got)
	}
	b := st.Networks["backend"]
	if !b.Managed || b.Exists || b.UnitState != model.UnitInactive || b.UnitName != "podcd-backend-network.service" {
		t.Fatalf("backend: %+v", b)
	}
	if st.Networks["foreign"].Managed {
		t.Fatal("a .network unit without podcd's header must not be claimed")
	}
	for _, not := range []string{"podman", "byhand"} {
		if _, ok := st.Networks[not]; ok {
			t.Errorf("%q is neither ours by unit nor by label and must not appear", not)
		}
	}
}

func TestInspectMarksTwoUnitFilesForOneNetwork(t *testing.T) {
	r, f := newRuntime(t, nil)
	u := writeNetworkUnit(t, r, model.Network{Name: "backend"})
	if err := os.WriteFile(filepath.Join(r.unitDir, "podcd-backend-old.network"), u.Content, 0o644); err != nil {
		t.Fatal(err)
	}
	f.respond = func(string, []string) (string, error) { return "[]", nil }
	state, err := r.Inspect(context.Background())
	if err != nil || !strings.Contains(state.Networks["backend"].Conflict, "two unit files") {
		t.Fatalf("want the network marked, got %v %+v", err, state.Networks["backend"])
	}
}

// A first ApplyNetwork writes the unit and starts its service, and nothing
// more: a network already there by that name is adopted, not replaced.
func TestApplyNetworkCreateWritesReloadsAndStarts(t *testing.T) {
	r, f := newRuntime(t, nil)
	n := model.Network{Name: "backend", Subnet: "10.90.0.0/24"}
	if err := r.ApplyNetwork(context.Background(), n); err != nil {
		t.Fatal(err)
	}
	u, _ := r.rend.RenderNetwork(n)
	if _, err := os.Stat(u.Path); err != nil {
		t.Fatalf("unit not written: %v", err)
	}
	want := []string{"systemctl --user daemon-reload", "systemctl --user start podcd-backend-network.service"}
	if got := calls(f); strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("want %v\n got %v", want, got)
	}
}

// A second ApplyNetwork is a change to a network podcd created, which Quadlet
// cannot do in place: stop the service (and with it every pod that requires
// it), remove the network, start the service so it is created anew.
func TestApplyNetworkUpdateRecreatesTheNetwork(t *testing.T) {
	r, f := newRuntime(t, nil)
	writeNetworkUnit(t, r, model.Network{Name: "backend", Subnet: "10.90.0.0/24"})
	if err := r.ApplyNetwork(context.Background(), model.Network{Name: "backend", Subnet: "10.91.0.0/24"}); err != nil {
		t.Fatal(err)
	}
	want := []string{
		"systemctl --user daemon-reload",
		"systemctl --user stop podcd-backend-network.service",
		"podman network rm backend",
		"systemctl --user start podcd-backend-network.service",
	}
	if got := changes(f); strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("want %v\n got %v", want, got)
	}
	content, _ := os.ReadFile(filepath.Join(r.unitDir, "podcd-backend.network"))
	if !strings.Contains(string(content), "Subnet=10.91.0.0/24") {
		t.Fatal("the unit on disk was not rewritten")
	}
}

func TestApplyNetworkUpdateToleratesANetworkPodmanNoLongerHas(t *testing.T) {
	r, f := newRuntime(t, func(bin string, args []string) (string, error) {
		if bin == "podman" && args[0] == "network" && args[1] == "rm" {
			return "", errors.New(`Error: unable to find network with name or ID backend: network not found`)
		}
		return "", nil
	})
	writeNetworkUnit(t, r, model.Network{Name: "backend"})
	if err := r.ApplyNetwork(context.Background(), model.Network{Name: "backend", Internal: true}); err != nil {
		t.Fatalf("a missing network is nothing to remove: %v", err)
	}
	if !f.has("systemctl", "start podcd-backend-network.service") {
		t.Fatal("the service must still be started")
	}
}

func TestApplyNetworkReportsANetworkStillInUse(t *testing.T) {
	r, _ := newRuntime(t, func(bin string, args []string) (string, error) {
		if bin == "podman" && args[0] == "network" && args[1] == "rm" {
			return "", errors.New(`Error: "backend" has associated containers with it. Use -f to forcibly delete containers and pods: network is being used`)
		}
		return "", nil
	})
	writeNetworkUnit(t, r, model.Network{Name: "backend"})
	err := r.ApplyNetwork(context.Background(), model.Network{Name: "backend", Internal: true})
	if err == nil || !strings.Contains(err.Error(), "so it can be recreated") || !strings.Contains(err.Error(), "being used") {
		t.Fatalf("want the in-use error surfaced, never forced: %v", err)
	}
}

func TestRemoveNetworkStopsDeletesTheUnitAndTheNetwork(t *testing.T) {
	r, f := newRuntime(t, func(bin string, args []string) (string, error) {
		if bin == "podman" && args[1] == "ls" {
			return `[{"name":"backend","labels":{"io.podcd.network":"backend"}}]`, nil
		}
		return "", nil
	})
	u := writeNetworkUnit(t, r, model.Network{Name: "backend"})
	if err := r.RemoveNetwork(context.Background(), "backend"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(u.Path); !os.IsNotExist(err) {
		t.Fatal("the unit should be gone")
	}
	want := []string{
		"systemctl --user stop podcd-backend-network.service",
		"podman network rm backend",
		"systemctl --user daemon-reload",
	}
	if got := changes(f); strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("want %v\n got %v", want, got)
	}
	for _, c := range f.calls {
		if strings.Contains(c.args, "--force") || strings.Contains(c.args, " -f") {
			t.Fatal("removing a network must never be forced")
		}
	}
}

func TestRemoveNetworkToleratesWhatIsAlreadyGone(t *testing.T) {
	r, _ := newRuntime(t, func(bin string, args []string) (string, error) {
		switch bin {
		case "systemctl":
			if args[1] == "stop" {
				return "", errors.New("Failed to stop podcd-backend-network.service: Unit podcd-backend-network.service not loaded.")
			}
		case "podman":
			if args[0] == "ps" || args[1] == "ls" {
				return "[]", nil
			}
			return "", errors.New("Error: unable to find network with name or ID backend: network not found")
		}
		return "", nil
	})
	if err := r.RemoveNetwork(context.Background(), "backend"); err != nil {
		t.Fatalf("nothing to stop and nothing to remove is success: %v", err)
	}
}

func TestRemoveNetworkLeavesAnAdoptedNetwork(t *testing.T) {
	r, f := newRuntime(t, func(bin string, args []string) (string, error) {
		if bin == "podman" && args[1] == "ls" {
			return `[{"name":"backend","labels":{}}]`, nil
		}
		return "", nil
	})
	u := writeNetworkUnit(t, r, model.Network{Name: "backend"})
	if err := r.RemoveNetwork(context.Background(), "backend"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(u.Path); !os.IsNotExist(err) {
		t.Fatal("the unit should be gone")
	}
	for _, c := range calls(f) {
		if strings.Contains(c, "network rm") {
			t.Fatal("a network podcd did not create must not be removed")
		}
	}
}

// attachedPsJSON is `podman ps --all --pod --format json`: api's pod (its infra container holds the network and
// carries no label), a hand-made pod, a plain container, and a labelled container no unit of this config names.
const attachedPsJSON = `[
 {"Id":"a1","Names":["1111-infra"],"IsInfra":true,"Networks":["front"],"PodName":"api","Labels":{}},
 {"Id":"a2","Names":["api-api"],"Networks":[],"PodName":"api","Labels":{"io.podcd.app":"api","io.podcd.managed":"true"}},
 {"Id":"b1","Names":["2222-infra"],"IsInfra":true,"Networks":["front"],"PodName":"byhand","Labels":{}},
 {"Id":"c1","Names":["stray"],"Networks":["front","podman"],"PodName":"","Labels":{}},
 {"Id":"d1","Names":["ghost-ghost"],"Networks":["front"],"PodName":"","Labels":{"io.podcd.app":"ghost","io.podcd.managed":"true"}}
]`

func TestInspectRecordsTheContainersItDoesNotManageOnANetwork(t *testing.T) {
	r, f := newRuntime(t, nil)
	writeUnit(t, r, app("api"), true)
	writeNetworkUnit(t, r, model.Network{Name: "front"})
	var psErr error
	f.respond = func(bin string, args []string) (string, error) {
		joined := strings.Join(args, " ")
		switch {
		case bin == "podman" && strings.HasPrefix(joined, "network ls"):
			return `[{"name":"front"},{"name":"podman"}]`, nil
		case bin == "podman" && joined == "ps --all --pod --format json":
			return attachedPsJSON, psErr
		case bin == "podman":
			return "[]", nil
		}
		return "", nil
	}
	st, err := r.Inspect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(st.Networks["front"].Attached, ","); got != "2222-infra,ghost-ghost,stray" {
		t.Fatalf("want every container on front but api's own, its infra container included, got %q", got)
	}
	if _, ok := st.Networks["podman"]; ok {
		t.Fatal("a network that is not podcd's is not reported")
	}

	psErr = errors.New("cannot connect to podman")
	if _, err := r.Inspect(context.Background()); err == nil || !strings.Contains(err.Error(), "listing the containers on each network") {
		t.Fatalf("a failed query fails the inspect, got %v", err)
	}
}

// A container attached since the pass inspected the host, or a host podcd cannot read, holds a recreate and a removal:
// nothing is written, reloaded, stopped or removed. The application's own containers hold nothing.
func TestAContainerAttachedLateHoldsTheNetwork(t *testing.T) {
	const own = `{"Names":["1111-infra"],"Networks":["front"],"PodName":"api"},{"Names":["api-api"],"Networks":["front"],"Labels":{"io.podcd.app":"api"}}`
	for name, tc := range map[string]struct {
		ps    string
		psErr error
		want  string // "": the network is changed
	}{
		"a container":              {ps: "[" + own + `,{"Names":["stray"],"Networks":["front"]}]`, want: `network "front" is held: container "stray" is attached and podcd does not manage it; remove it from the network to continue`},
		"only podcd's label":       {ps: "[" + own + `,{"Names":["ghost"],"Networks":["front"],"Labels":{"io.podcd.app":"ghost","io.podcd.managed":"true"}}]`, want: `container "ghost" is attached`},
		"on another network":       {ps: "[" + own + `,{"Names":["stray"],"Networks":["podman"]}]`},
		"a container with no name": {ps: "[" + own + `,{"Id":"c1","Names":[],"Networks":["front"]}]`, want: `container "c1" is attached`},
		"a truncated answer":       {ps: "[" + own, want: `network "front" is held: podcd could not verify which containers are attached to it; it tries again on the next pass: `},
		"podman cannot be read":    {psErr: errors.New("cannot connect to podman"), want: `network "front" is held: podcd could not verify which containers are attached to it; it tries again on the next pass: `},
	} {
		for op, change := range map[string]func(*Runtime) error{
			"recreate": func(r *Runtime) error {
				return r.ApplyNetwork(context.Background(), model.Network{Name: "front", Internal: true})
			},
			"removal": func(r *Runtime) error { return r.RemoveNetwork(context.Background(), "front") },
		} {
			t.Run(op+"/"+name, func(t *testing.T) {
				r, f := newRuntime(t, func(bin string, args []string) (string, error) {
					switch joined := bin + " " + strings.Join(args, " "); {
					case strings.HasPrefix(joined, "podman network ls"):
						return `[{"name":"front","labels":{"io.podcd.network":"front"}}]`, nil
					case joined == "podman ps --all --pod --format json":
						return tc.ps, tc.psErr
					}
					return "", nil
				})
				writeUnit(t, r, app("api"), true)
				old := writeNetworkUnit(t, r, model.Network{Name: "front"})
				err := change(r)
				if tc.want == "" {
					if err != nil || !f.has("podman", "network rm front") {
						t.Fatalf("want the network changed, got %v, %v", err, changes(f))
					}
					return
				}
				var held *runtime.NetworkHeldError
				if !errors.As(err, &held) || held.Network != "front" || !strings.Contains(err.Error(), tc.want) || !errors.Is(err, tc.psErr) && tc.psErr != nil {
					t.Fatalf("want %q, got %v", tc.want, err)
				}
				if content, _ := os.ReadFile(old.Path); string(content) != string(old.Content) || len(changes(f)) > 0 {
					t.Fatalf("want nothing changed, got %v and unit\n%s", changes(f), content)
				}
			})
		}
	}
}

// A network whose unit is Git's already and whose service is down is started, not recreated, under a container that
// is not podcd's. One that lacks Git's subnet must be recreated, so it is held.
func TestAnUnchangedNetworkIsStartedUnderAContainer(t *testing.T) {
	for subnet, started := range map[string]bool{"10.90.0.0/24": true, "10.91.0.0/24": false} {
		r, f := newRuntime(t, func(bin string, args []string) (string, error) {
			switch joined := bin + " " + strings.Join(args, " "); {
			case strings.HasPrefix(joined, "podman network ls"):
				return `[{"name":"front","subnets":[{"subnet":"` + subnet + `"}]}]`, nil
			case joined == "podman ps --all --pod --format json":
				return `[{"Names":["stray"],"Networks":["front"]}]`, nil
			}
			return "", nil
		})
		net := model.Network{Name: "front", Subnet: "10.90.0.0/24"}
		writeNetworkUnit(t, r, net)
		err := r.ApplyNetwork(context.Background(), net)
		want := []string{"systemctl --user daemon-reload", "systemctl --user start podcd-front-network.service"}
		if !started {
			want = nil
		}
		if (err == nil) != started || !slices.Equal(changes(f), want) {
			t.Errorf("subnet %s: want started %v, got %v, %v", subnet, started, err, changes(f))
		}
	}
}

// A recreate that fails puts the previous network back from the old unit, and says so only when podman lists it:
// the removal refused (the network never left), or the new network refused and the old one created again. One that
// does not start, or that podman does not list after, is reported as lost.
func TestAFailedRecreatePutsThePreviousNetworkBack(t *testing.T) {
	for name, tc := range map[string]struct {
		failRm     bool
		failStarts int  // how many starts of the network's service fail: 1 is the new network, 2 the old one too
		listed     bool // podman lists the network after the restore
		lost       bool
	}{
		"removal refused":                    {failRm: true, listed: true},
		"new one refused, old one back":      {failStarts: 1, listed: true},
		"new one refused, old one refused":   {failStarts: 2, lost: true},
		"new one refused, old one not there": {failStarts: 1, lost: true},
	} {
		t.Run(name, func(t *testing.T) {
			starts := 0
			r, f := newRuntime(t, func(bin string, args []string) (string, error) {
				switch call := bin + " " + strings.Join(args, " "); {
				case tc.failRm && strings.HasPrefix(call, "podman network rm"):
					return "", errors.New("injected: network is being used")
				case strings.HasPrefix(call, "systemctl --user start"):
					if starts++; starts <= tc.failStarts {
						return "", errors.New("injected: subnet is already used")
					}
				case strings.HasPrefix(call, "podman network ls") && tc.listed:
					return `[{"name":"backend","labels":{"io.podcd.network":"backend"}}]`, nil
				case strings.HasPrefix(call, "podman network ls"):
					return "[]", nil
				}
				return "", nil
			})
			old := writeNetworkUnit(t, r, model.Network{Name: "backend"})
			err := r.ApplyNetwork(context.Background(), model.Network{Name: "backend", Internal: true})
			if err == nil || errors.Is(err, runtime.ErrNetworkLost) != tc.lost || strings.Contains(err.Error(), "podcd restored the previous network") == tc.lost {
				t.Fatalf("want the recreate to fail, lost %v, got %v", tc.lost, err)
			}
			if content, _ := os.ReadFile(old.Path); string(content) != string(old.Content) {
				t.Fatalf("want the old unit back, got\n%s", content)
			}
			got := strings.Join(calls(f), "\n")
			if i := strings.LastIndex(got, "daemon-reload"); i < 0 || !strings.Contains(got[i:], "systemctl --user start podcd-backend-network.service") {
				t.Fatalf("want the old unit read and started, got\n%s", got)
			}
		})
	}
}

// A network that cannot be removed keeps its unit: it stays podcd's, and the next removal tries again.
func TestRemoveNetworkKeepsTheUnitWhileTheNetworkIsNotGone(t *testing.T) {
	r, _ := newRuntime(t, func(bin string, args []string) (string, error) {
		switch {
		case bin == "podman" && args[1] == "ls":
			return `[{"name":"backend","labels":{"io.podcd.network":"backend"}}]`, nil
		case bin == "podman" && args[1] == "rm":
			return "", errors.New(`Error: "backend" has associated containers with it: network is being used`)
		}
		return "", nil
	})
	u := writeNetworkUnit(t, r, model.Network{Name: "backend"})
	if err := r.RemoveNetwork(context.Background(), "backend"); err == nil {
		t.Fatal("want the removal to fail")
	}
	if _, err := os.Stat(u.Path); err != nil {
		t.Fatalf("want the unit kept: %v", err)
	}
}
