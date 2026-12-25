package e2e

// An application that does not start again after its network is recreated: another process took its host port. The
// same story runs on podman and on docker.

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/podcd/podcd/pkg/reconciler"
)

const takenPort = 18096

func TestFailedRestartEndToEnd(t *testing.T) { failedRestart(t, podmanLate(t)) }

func TestDockerFailedRestartEndToEnd(t *testing.T) { failedRestart(t, dockerLate(t)) }

func failedRestart(t *testing.T, rt lateRuntime) {
	ctx := context.Background()
	repoDir := t.TempDir()
	subnet := func(s string) {
		write(t, filepath.Join(repoDir, "restart.yaml"), fmt.Sprintf(`apiVersion: gitops.podcd.io/v1
kind: Network
metadata:
  name: %[1]s
spec:
  subnet: %[2]s
---
apiVersion: v1
kind: Pod
metadata:
  name: %[3]s
  annotations:
    io.podcd.networks: %[1]s
spec:
  restartPolicy: Always
  containers:
    - name: web
      image: %[5]s
      ports:
        - containerPort: 80
          hostPort: %[6]d
          hostIP: 127.0.0.1
---
apiVersion: v1
kind: Pod
metadata:
  name: %[4]s
  annotations:
    io.podcd.networks: %[1]s
spec:
  restartPolicy: Always
  containers:
    - name: web
      image: %[5]s
---
apiVersion: gitops.podcd.io/v1
kind: Host
metadata:
  name: %[7]s
spec:
  applications: [%[3]s, %[4]s]
`, lateFirst, s, lateOne, lateTwo, rt.digest, takenPort, lateHost))
	}
	subnet("10.94.11.0/24")
	gitInit(t, repoDir)

	cfg := rt.cfg
	cfg.Host = lateHost
	cfg.Repository.Name, cfg.Repository.URL, cfg.Repository.Revision = "infra", repoDir, "main"
	hook := &beforeChange{do: map[string]func(){}}
	engine, err := reconciler.NewEngine(cfg, slog.New(hook))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Reconcile(ctx, reconciler.Options{}); err != nil {
		t.Fatalf("first pass: %v", err)
	}

	// The recreate stops both applications. Something else takes the port of the first before podcd restarts it.
	subnet("10.94.12.0/24")
	gitCommit(t, repoDir, "move the network")
	var taken net.Listener
	hook.do[lateOne] = func() {
		l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", takenPort))
		if err != nil {
			t.Fatalf("taking the port: %v", err)
		}
		t.Cleanup(func() { _ = l.Close() })
		taken = l
	}
	res, err := engine.Reconcile(ctx, reconciler.Options{})
	if taken == nil || err == nil || !strings.Contains(err.Error(), "restarting "+lateOne+": ") || strings.Contains(err.Error(), lateTwo) {
		t.Fatalf("want the pass to fail with %s alone, got %v", lateOne, err)
	}
	if got := appliedSummary(res); got != "update network "+lateFirst+", restart "+lateTwo {
		t.Fatalf("want %s restarted, got %q", lateTwo, got)
	}
	two := rt.containers(t, lateTwo)
	if strings.Contains(two, "running=false") || rt.subnetOf(t, lateFirst) != "10.94.12.0/24" {
		t.Fatalf("want %s running on the new network, got\n%s", lateTwo, two)
	}

	// The next pass still names it, and leaves the other one alone.
	res, err = engine.Reconcile(ctx, reconciler.Options{})
	t.Logf("while the port is taken: applied %q, error: %v", appliedSummary(res), err)
	if err == nil || !strings.Contains(err.Error(), lateOne) || rt.containers(t, lateTwo) != two {
		t.Fatalf("want %s reported and %s left running, got %v", lateOne, lateTwo, err)
	}

	// The port is free again: the application comes back.
	_ = taken.Close()
	for range 15 {
		if _, err = engine.Reconcile(ctx, reconciler.Options{}); err == nil {
			break
		}
		time.Sleep(2 * time.Second)
	}
	if err != nil || strings.Contains(rt.containers(t, lateOne), "running=false") {
		t.Fatalf("want %s back once its port is free, got %v", lateOne, err)
	}
}
