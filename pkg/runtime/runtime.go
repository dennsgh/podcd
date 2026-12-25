// Package runtime is the boundary between the reconciler and whatever actually
// runs containers.
//
// The interface is deliberately small. A runtime observes, applies one
// application, removes one application, restarts one application, and answers
// whether one application is healthy. Deciding *which* of those to do is the
// planner's job, not the runtime's.
package runtime

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/podcd/podcd/pkg/model"
	"github.com/podcd/podcd/pkg/renderer"
)

// ErrNotImplemented is returned by runtimes that exist but are not finished.
var ErrNotImplemented = errors.New("not implemented")

// ErrRolledBack matches an Apply error after which the previous version is back as it was.
var ErrRolledBack = errors.New("rolled back")

// ErrWarning matches an Apply error after which the application runs as specified: a note, not a failure.
var ErrWarning = errors.New("warning")

// ErrRecovery matches an Apply or Restart error after which the version an interrupted update replaced is not back.
var ErrRecovery = errors.New("recovery failed")

// Runtime manages containerized applications on this host.
type Runtime interface {
	// Name identifies the runtime, e.g. "podman".
	Name() string

	// Available reports whether this runtime can be used here
	Available(ctx context.Context) (bool, string)

	// Inspect observes everything this runtime manages on the host.
	Inspect(ctx context.Context) (model.ActualState, error)

	// Apply makes one application exist and run as specified.
	// It must be safe to call when the application already exists and is already correct.
	Apply(ctx context.Context, app model.Application) error

	// Remove stops an application and removes its definition.
	// It never removes volumes: data outlives configuration.
	Remove(ctx context.Context, app string) error

	// Restart restarts an application that is already defined.
	Restart(ctx context.Context, app string) error

	// Health probes one application.
	Health(ctx context.Context, app model.Application) (model.Health, error)

	// Logs returns recent log output, for debugging on the host.
	Logs(ctx context.Context, app string, lines int) (string, error)

	// ApplyNetwork makes one network exist as specified. Like Apply, it is
	// safe to call when the network already exists and is already correct.
	// A network whose definition changed is recreated, which stops every
	// application on it; the planner restarts those afterwards. Before a
	// recreate stops anything it checks the network again (RecheckNetwork).
	ApplyNetwork(ctx context.Context, net model.Network) error

	// StartNetwork brings back a network whose definition on disk is the
	// specified one. It creates a network that is missing, and leaves one that
	// exists and everything on it alone.
	StartNetwork(ctx context.Context, net model.Network) error

	// RemoveNetwork removes a network's definition and the network itself.
	// It fails, rather than forces, when something still uses the network, and
	// checks the network again (RecheckNetwork) before it stops anything.
	RemoveNetwork(ctx context.Context, network string) error

	// PruneImages removes every image no container uses and returns how many.
	PruneImages(ctx context.Context) (int, error)

	// Login stores credentials for one registry where this runtime's pulls
	// read them. The password travels on stdin, never in arguments.
	Login(ctx context.Context, server, username, password string) error
}

// ErrNetworkLost is in the error of a network recreate that failed and could not put the previous network back:
// the network does not exist, and what ran on it cannot start.
var ErrNetworkLost = errors.New("podcd could not restore the previous network")

// NetworkHeldError is what ApplyNetwork (a recreate) and RemoveNetwork return when they changed and stopped nothing:
// a container that no application of this config owns is on the network, or podcd could not verify what is. It is no
// failed recreate.
type NetworkHeldError struct {
	Network    string
	Containers []string // found on the network; empty with Err
	Err        error    // why podcd could not verify what is attached: it found no container, nor that there is none
}

func (e *NetworkHeldError) Error() string {
	return fmt.Sprintf("network %q is held: %s", e.Network, e.Why())
}

func (e *NetworkHeldError) Unwrap() error { return e.Err }

// Why is the reason without the network's name. When podcd could not verify what is attached, the caller adds the next
// step: a pass and a command try again in different ways.
func (e *NetworkHeldError) Why() string {
	if e.Err != nil {
		return fmt.Sprintf("podcd could not verify which containers are attached to it (%v)", e.Err)
	}
	return AttachedReason(e.Containers)
}

// AttachedReason says why the containers on a network that are not podcd's hold it, and the next step.
func AttachedReason(containers []string) string {
	return fmt.Sprintf("container %q is attached and podcd does not manage it; remove it from the network to continue", strings.Join(containers, `", "`))
}

// RecheckNetwork reads the host again, right before a network is recreated or removed: a container may be attached
// since the pass inspected it. The ownership rules are Inspect's. The error is a *NetworkHeldError, or that of a
// cancelled ctx.
func RecheckNetwork(ctx context.Context, rt Runtime, network string) error {
	st, err := rt.Inspect(ctx)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		return &NetworkHeldError{Network: network, Err: err}
	}
	cur := st.Networks[network]
	if cur.Exists && len(cur.Attached) > 0 {
		return &NetworkHeldError{Network: network, Containers: cur.Attached}
	}
	return nil
}

// CheckOwnership marks, after Inspect, an application whose evidence disagrees as an ownership conflict: a unit file
// without podcd's header whose application podcd-labelled containers name, or a unit file named after one application
// whose header names another while containers labelled for the first have no unit of their own. Nothing is guessed.
func CheckOwnership(state model.ActualState) {
	conflict := func(name, why string) {
		a := state.Apps[name]
		if a.Conflict != "" {
			why = a.Conflict + "; " + why
		}
		a.Conflict = why
		state.Apps[name] = a
	}
	for _, name := range state.Names() {
		a := state.Apps[name]
		if a.UnitFile == "" {
			continue
		}
		if !a.Managed && len(a.Containers) > 0 {
			conflict(name, fmt.Sprintf("ownership conflict: unit %s has no podcd header, but containers labelled %s are podcd's", a.UnitFile, name))
			continue
		}
		file, ok := renderer.AppFromFileName(filepath.Base(a.UnitFile))
		if other, found := state.Apps[file]; ok && file != name && found && other.UnitFile == "" && len(other.Containers) > 0 {
			why := fmt.Sprintf("ownership conflict: the header of unit %s mentions %s, but its file name and the containers' labels say %s", a.UnitFile, name, file)
			conflict(name, why)
			conflict(file, why)
		}
	}
}
