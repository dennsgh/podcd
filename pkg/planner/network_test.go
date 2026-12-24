package planner

import (
	"strings"
	"testing"

	"github.com/podcd/podcd/pkg/model"
)

func network(name, subnet string) model.Network {
	return model.Network{Name: name, Subnet: subnet}
}

// appOn returns an application that joins net through podcd's own unit.
func appOn(name string, net string) model.Application {
	a := app(name, "img@sha256:a")
	a.Networks = []string{net}
	a.ManagedNetworks = []string{net}
	return a
}

// existing builds the actual state for a network exactly in sync.
func existing(t *testing.T, n model.Network) model.ActualNetwork {
	t.Helper()
	u, err := rend().RenderNetwork(n)
	if err != nil {
		t.Fatal(err)
	}
	return model.ActualNetwork{
		Name: n.Name, Managed: true, UnitFile: u.Path, UnitFileHash: model.HashBytes(u.Content),
		UnitContent: u.Content, SpecHash: u.SpecHash, UnitName: u.ServiceName, UnitState: model.UnitActive, Exists: true,
	}
}

func withNetworks(s model.ActualState, nets ...model.ActualNetwork) model.ActualState {
	s.Networks = map[string]model.ActualNetwork{}
	for _, n := range nets {
		s.Networks[n.Name] = n
	}
	return s
}

// summary renders a plan as "kind:type:name" lines, in plan order.
func summary(p model.Plan) []string {
	var out []string
	for _, a := range p.Changes() {
		out = append(out, string(a.Kind)+":"+string(a.Type)+":"+a.App)
	}
	return out
}

func TestNetworkIsCreatedBeforeThePodThatJoinsIt(t *testing.T) {
	d := desired(appOn("api", "backend"))
	d.Networks = []model.Network{network("backend", "10.90.0.0/24")}
	p, err := Build(d, actual(), rend(), Options{Prune: true})
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(summary(p), " ")
	if got != "network:create:backend :create:api" {
		t.Fatalf("want the network first, got %q", got)
	}
	if p.Actions[0].Network == nil || p.Actions[0].Network.Name != "backend" {
		t.Fatal("the network action must carry its spec")
	}
}

func TestNetworkInSyncIsANoOp(t *testing.T) {
	n := network("backend", "10.90.0.0/24")
	a := appOn("api", "backend")
	d := desired(a)
	d.Networks = []model.Network{n}
	p, err := Build(d, withNetworks(actual(running(t, a)), existing(t, n)), rend(), Options{Prune: true})
	if err != nil {
		t.Fatal(err)
	}
	if !p.Empty() {
		t.Fatalf("want nothing to do, got %v", summary(p))
	}
}

// Quadlet cannot change a network in place, so a changed one is recreated,
// and every pod on it - whose own unit did not change - is restarted after.
func TestChangedNetworkIsRecreatedAndItsPodsRestarted(t *testing.T) {
	old := network("backend", "10.90.0.0/24")
	a, b := appOn("api", "backend"), appOn("worker", "backend")
	other := app("other", "img@sha256:a")
	d := desired(a, b, other)
	d.Networks = []model.Network{network("backend", "10.91.0.0/24")}

	p, err := Build(d, withNetworks(actual(running(t, a), running(t, b), running(t, other)), existing(t, old)), rend(), Options{Prune: true})
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(summary(p), " ")
	if got != "network:update:backend :restart:api :restart:worker" {
		t.Fatalf("want recreate then restarts of the pods on it only, got %q", got)
	}
	if !strings.Contains(p.Actions[0].Reason, "recreates") {
		t.Fatalf("reason: %q", p.Actions[0].Reason)
	}
	var details string
	for _, l := range p.Actions[0].Details {
		details += l + "\n"
	}
	if !strings.Contains(details, "- Subnet=10.90.0.0/24") || !strings.Contains(details, "+ Subnet=10.91.0.0/24") {
		t.Fatalf("want the changed line explained, got %q", details)
	}
}

func TestNetworkUnitPresentButNetworkGoneIsRestarted(t *testing.T) {
	n := network("backend", "")
	a := appOn("api", "backend")
	d := desired(a)
	d.Networks = []model.Network{n}
	cur := existing(t, n)
	cur.Exists = false
	p, err := Build(d, withNetworks(actual(running(t, a)), cur), rend(), Options{Prune: true})
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(summary(p), " "); got != "network:restart:backend" {
		t.Fatalf("got %q", got)
	}
}

// Removing the last pod on a network removes the network, after the pod.
func TestOrphanNetworkIsRemovedAfterItsPods(t *testing.T) {
	n := network("backend", "")
	a := appOn("api", "backend")
	p, err := Build(desired(), withNetworks(actual(running(t, a)), existing(t, n)), rend(), Options{Prune: true})
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(summary(p), " "); got != ":delete:api network:delete:backend" {
		t.Fatalf("want the pod gone before the network, got %q", got)
	}
	if !p.Actions[1].Destructive {
		t.Fatal("removing a network is destructive")
	}

	noPrune, _ := Build(desired(), withNetworks(actual(), existing(t, n)), rend(), Options{Prune: false})
	if !noPrune.Empty() || len(noPrune.Actions) != 1 || !strings.Contains(noPrune.Actions[0].Reason, "pruning is disabled") {
		t.Fatalf("with pruning off the orphan is reported, not removed: %+v", noPrune.Actions)
	}
}

// A network whose only pod could not be compiled this round is kept: the
// pod's unit on disk still names it.
func TestNetworkOfAProtectedApplicationIsKept(t *testing.T) {
	n := network("backend", "")
	a := appOn("api", "backend")
	act := withNetworks(actual(running(t, a)), existing(t, n))
	p, err := Build(desired(), act, rend(), Options{Prune: true, Protected: map[string]bool{"api": true}})
	if err != nil {
		t.Fatal(err)
	}
	if !p.Empty() {
		t.Fatalf("want nothing removed, got %v", summary(p))
	}
}

// A network a degraded application's version on disk joins is kept: that version still runs on it.
func TestNetworkOfADegradedApplicationIsKept(t *testing.T) {
	n := network("backend", "")
	cur := running(t, appOn("api", "backend"))
	cur.ManifestContent = []byte("kind: Pod\n")
	act := withNetworks(actual(cur), existing(t, n))
	p, err := Build(desired(app("api", "img@sha256:b")), act, rend(), Options{Prune: true, Degraded: map[string]string{"api": "used up"}})
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(summary(p), " "); got != "" {
		t.Fatalf("want nothing removed, got %q", got)
	}
}

func TestUnmanagedNetworkUnitIsRefused(t *testing.T) {
	d := desired(appOn("api", "backend"))
	d.Networks = []model.Network{network("backend", "")}
	foreign := model.ActualNetwork{Name: "backend", Managed: false, UnitFile: "/units/podcd-backend.network", Exists: true}
	_, err := Build(d, withNetworks(actual(), foreign), rend(), Options{Prune: true})
	if err == nil || !strings.Contains(err.Error(), "not managed by podcd") {
		t.Fatalf("want a refusal, got %v", err)
	}
	// A foreign one Git does not name is simply left alone.
	p, err := Build(desired(), withNetworks(actual(), foreign), rend(), Options{Prune: true})
	if err != nil || !p.Empty() {
		t.Fatalf("got %v %v", summary(p), err)
	}
}

// A renamed network: the new one comes, the pod moves, then the old one goes: the pod's old version runs on it until
// its update.
func TestFullOrderingAcrossKinds(t *testing.T) {
	oldNet, newNet := network("old", ""), network("new", "")
	oldApp := appOn("gone", "old")
	stay := appOn("api", "old")
	moved := appOn("api", "new")
	d := desired(moved)
	d.Networks = []model.Network{newNet}
	p, err := Build(d, withNetworks(actual(running(t, oldApp), running(t, stay)), existing(t, oldNet)), rend(), Options{Prune: true})
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(summary(p), " ")
	want := ":delete:gone network:create:new :update:api network:delete:old"
	if got != want {
		t.Fatalf("want %q\n got %q", want, got)
	}
}

// A degraded application keeps the version on disk: no update to Git's version, but a restart when the one on disk
// goes down, judged by its own init containers and networks (#64).
func TestADegradedApplicationRestartsTheVersionOnDisk(t *testing.T) {
	old := appOn("api", "backend")
	manifest := "apiVersion: v1\nkind: Secret\nmetadata:\n  name: s\n---\napiVersion: v1\nkind: Pod\nmetadata:\n  name: api\nspec:\n  initContainers:\n    - name: setup\n      image: img@sha256:a\n  containers:\n    - name: api\n      image: img@sha256:a\n"
	old.SetManifest([]byte(manifest))
	bad := app("api", "img@sha256:b") // no init container, no network
	net := network("backend", "10.90.0.0/24")
	cases := []struct {
		name     string
		change   func(*model.ActualApp)
		newNet   string
		degraded bool
		want     string
	}{
		{"not degraded", func(*model.ActualApp) {}, "", false, ":update:api"},
		{"running", func(*model.ActualApp) {}, "", true, ""},
		{"its init container exited", func(c *model.ActualApp) {
			c.Containers = []model.ContainerStatus{{Name: "api-setup", State: "exited"}, {Name: "api-api", State: "running"}}
		}, "", true, ""},
		{"unit failed", func(c *model.ActualApp) { c.UnitState = model.UnitFailed }, "", true, ":restart:api"},
		// systemd restarts it already: reported, not restarted (a restart resets its count).
		{"its unit crash-loops", func(c *model.ActualApp) { c.UnitState, c.UnitRestarts = model.UnitRestarting, 3 }, "", true, ""},
		{"container died", func(c *model.ActualApp) {
			c.Containers = []model.ContainerStatus{{Name: "api-api", State: "exited"}}
		}, "", true, ":restart:api"},
		{"its network recreated", func(*model.ActualApp) {}, "10.91.0.0/24", true, "network:update:backend :restart:api"},
		// The version on disk first, so a failed update puts back a running version; not one cut short: the apply
		// puts the marker's version back first.
		{"not degraded, its network recreated", func(*model.ActualApp) {}, "10.91.0.0/24", false, "network:update:backend :restart:api :update:api"},
		{"an update cut short, its network recreated", func(c *model.ActualApp) { c.UnitFileHash = model.InterruptedUpdate + c.UnitFileHash },
			"10.91.0.0/24", false, "network:update:backend :update:api"},
	}
	for _, c := range cases {
		cur := running(t, old)
		cur.ManifestContent = []byte(manifest)
		c.change(&cur)
		d := desired(bad)
		s := withNetworks(actual(cur), existing(t, net))
		if c.newNet != "" {
			d.Networks = []model.Network{network("backend", c.newNet)}
		} else {
			d.Networks = []model.Network{net}
		}
		p, err := Build(d, s, rend(), Options{Prune: true, Degraded: map[string]string{"api": map[bool]string{true: "used up"}[c.degraded]}})
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(summary(p), " "); got != c.want {
			t.Errorf("%s: plan %q, want %q", c.name, got, c.want)
		}
		for _, a := range p.Actions {
			if a.Kind == "" && c.degraded && a.Degraded != "used up" {
				t.Errorf("%s: action %+v does not say it is degraded", c.name, a)
			}
		}
	}

	// Gone from the host: no previous version to protect, Git's version is created and not called degraded.
	p, err := Build(desired(bad), actual(), rend(), Options{Prune: true, Degraded: map[string]string{"api": "used up"}})
	if err != nil || p.Actions[0].Type != model.ActionCreate || p.Actions[0].Degraded != "" {
		t.Errorf("a degraded application gone from the host: %+v, %v", p.Actions, err)
	}
	// In sync with Git: not degraded, whatever the record says.
	p, err = Build(desired(bad), actual(running(t, bad)), rend(), Options{Prune: true, Degraded: map[string]string{"api": "used up"}})
	if err != nil || p.Actions[0].Degraded != "" || p.Actions[0].Reason != "up to date" {
		t.Errorf("an application in sync: %+v, %v", p.Actions, err)
	}
}

// A degraded application whose unit or manifest is gone has no version on disk to restart: Git's is applied.
func TestADegradedApplicationWithoutItsFilesIsUpdated(t *testing.T) {
	gone := map[string]func(*model.ActualApp){
		"unit": func(c *model.ActualApp) {
			c.UnitFile, c.UnitFileHash, c.UnitContent, c.UnitState = "", "", nil, model.UnitMissing
		},
		"manifest": func(c *model.ActualApp) {
			c.UnitFileHash, c.ManifestContent, c.UnitState = "manifest-drift:"+c.UnitFileHash, nil, model.UnitFailed
		},
	}
	for name, change := range gone {
		cur := running(t, app("api", "img@sha256:a"))
		cur.ManifestContent = []byte("kind: Pod\n")
		change(&cur)
		p, err := Build(desired(app("api", "img@sha256:b")), actual(cur), rend(), Options{Prune: true, Degraded: map[string]string{"api": "used up"}})
		if err != nil || p.Actions[0].Type != model.ActionUpdate || p.Actions[0].Degraded != "" {
			t.Errorf("%s gone: %+v, %v; want Git's version applied, not called degraded", name, p.Actions, err)
		}
	}
}

// A held network is planned as held, with why: never as one Git no longer needs.
func TestAHeldNetworkIsPlannedAsHeld(t *testing.T) {
	cur := model.ActualNetwork{Name: "front", Managed: true, UnitFile: "/units/podcd-front.network", Exists: true, UnitState: model.UnitActive}
	actual := model.ActualState{Apps: map[string]model.ActualApp{}, Networks: map[string]model.ActualNetwork{"front": cur}}
	p, err := Build(model.DesiredState{}, actual, rend(), Options{Held: map[string]string{"front": "it must be recreated, but refused or foreign application old uses it"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Actions) != 1 || p.Actions[0].Type != model.ActionNoOp || !strings.HasPrefix(p.Actions[0].Reason, "held: it must be recreated") {
		t.Fatalf("want front held, with why, got %+v", p.Actions)
	}
}

// A recreate that failed after its unit was written leaves the unit as Git wants it and the network as it was: the
// subnet the network has, not the unit alone, says it is still to be recreated.
func TestANetworkWithTheWrongSubnetIsRecreated(t *testing.T) {
	net := model.Network{Name: "front", Subnet: "10.89.5.0/24"}
	u, err := rend().RenderNetwork(net)
	if err != nil {
		t.Fatal(err)
	}
	cur := model.ActualNetwork{Name: "front", Managed: true, UnitFile: u.Path, UnitFileHash: model.HashBytes(u.Content), UnitContent: u.Content,
		Exists: true, UnitState: model.UnitActive, Subnets: []string{"10.89.1.0/24"}}
	actual := model.ActualState{Apps: map[string]model.ActualApp{}, Networks: map[string]model.ActualNetwork{"front": cur}}
	p, err := Build(model.DesiredState{Networks: []model.Network{net}}, actual, rend(), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Actions) != 1 || p.Actions[0].Type != model.ActionUpdate || !strings.Contains(p.Actions[0].Reason, "subnet 10.89.1.0/24") {
		t.Fatalf("want front recreated, got %+v", p.Actions)
	}
}

// The runtime reports a subnet masked: one Git writes with host bits set is the same subnet.
func TestASubnetWithHostBitsIsTheSameSubnet(t *testing.T) {
	cur := model.ActualNetwork{Exists: true, Subnets: []string{"10.89.1.0/24", "fd00::/64"}}
	if SubnetDiffers(cur, model.Network{Subnet: "10.89.1.5/24"}) {
		t.Fatal("10.89.1.5/24 is 10.89.1.0/24")
	}
	if !SubnetDiffers(cur, model.Network{Subnet: "10.89.2.0/24"}) {
		t.Fatal("10.89.2.0/24 is another subnet")
	}
}
