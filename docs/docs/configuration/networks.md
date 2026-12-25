---
id: networks
title: Networks
---

## Pod Networks

Pods reach each other by name over a shared podman network. A `Network` document declares a podman network.
`podcd` creates it on hosts with applications that need it, and recreates it when it changes. podcd removes it when nothing on the host uses it.

```yaml
apiVersion: gitops.podcd.io/v1
kind: Network
metadata:
  name: backend
spec:
  driver: bridge          # bridge (default), macvlan, ipvlan
  subnet: 10.90.0.0/24
  gateway: 10.90.0.1
  ipRange: 10.90.0.128/25
  internal: false         # true: no route out of the host
  ipv6: false
  disableDNS: false
  dns: [10.90.0.53]
  options: {mtu: "1400"}  # driver options, --opt key=value
```

Every field is optional. `spec: {}` is a bridge network with podman's defaults.

```bash
podcd create network backend >> networks.yaml
podcd create network backend --subnet 10.90.0.0/24 --gateway 10.90.0.1 --internal
```

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: api
  annotations:
    io.podcd.networks: "backend"
```

podcd does not create a `Network` that no pod joins. When the last pod on a host leaves a network, podcd removes it in the same pass.

A network name with no `Network` document refers to a network already on the host (e.g. podman's `podman`, or one made by hand). podcd joins it and otherwise leaves it alone. podcd refuses `host`: that is the host's own network. A pod gets it with `hostNetwork: true`, where the host's `podPolicy` sets `allowHostNetwork: true`.

## What podcd writes

A Quadlet `.network` unit next to the pods' `.kube` units:

```text
~/.config/containers/systemd/podcd-backend.network
```

```ini
# Managed by podcd - do not edit. Change Git instead.
# podcd-network: backend
# podcd-spec-hash: 3f2a...
# podcd-renderer: 1

[Unit]
Description=podcd network backend

[Network]
NetworkName=backend
Label=io.podcd.managed=true
Label=io.podcd.network=backend
Subnet=10.90.0.0/24
Gateway=10.90.0.1

[Install]
WantedBy=default.target
```

Quadlet turns it into `podcd-backend-network.service`, a oneshot that runs `podman network create --ignore ... backend`. The pod's unit refers to the network by its unit file:

```ini
[Kube]
Yaml=/home/podcd/.local/state/podcd/kube/api.yaml
Network=podcd-backend.network
```

Quadlet resolves that to `--network=backend`, plus `Requires=`/`After=` on the network's service.
`podcd status` shows:
```text
networks
  NETWORK  UNIT    PODMAN
  backend  active  exists
```

## Lifecycle

The rendered `.network` unit is compared with the one on disk, as for pods:

- no unit for it -> **create**: write the unit, start its service
- the unit differs from what Git renders -> **update**: the network is recreated
- the unit is right but podman has no such network, or the service is not active -> **restart**: run the service again
- a managed network that no pod on this host mentions any more -> **delete**: stop the service, remove the unit, `podman network rm`

Order within a pass: application deletes, network deletes, network creates and updates, then application restarts, updates and creates. An application on a recreated network restarts before its own update too.

Two kinds of network wait for an update before podcd deletes them: a network that an update moves an application off, and a network that the version restored from an interrupted update joins. podcd deletes them after that update, and not at all in a pass where an update rolled back or waits for another network.

### Changing a network

A `Network` change causes a brief outage for everything on it.

Podman cannot change a network in place, so `podcd` stops the network's service, which stops every pod on it.
It then runs `podman network rm`, starts the service to create the network fresh, and restarts every pod on it in the same pass:

```text
  ~ update network backend - configuration in Git changed; podcd recreates the network and restarts every application on it
      - Subnet=10.90.0.0/24
      + Subnet=10.91.0.0/24
  > restart api - network backend is recreated
  > restart worker - network backend is recreated
```

### Adoption

When a `Network` document first appears for a name the host already has, podcd writes the unit, and `--ignore` keeps the existing network. So podcd adopts the stray network. The next change to the document recreates it with the declared settings. Until then, removing the document removes only the unit: podcd deletes only networks that carry its `io.podcd.network` label.

### Removal

podcd removes a network after every pod on it is gone. While a container that is not podcd's is attached, podcd holds the network (`Git dropped it, but container ... is attached`) until you detach the container.

`podcd remove --all`, `prune` and `teardown` remove managed networks after the applications. They skip a network that an application they leave, or such a container, still uses, and list each one with the reason: `networks in use, left alone: backend (application legacy uses it)`. `podcd remove NAME` removes applications only.

## Overrides and templates

`networkOverrides` on an `Environment`, `Group` or `Host` merges into the spec, with the same precedence as application overrides. It is a separate key, so a network and an application may share a name:

```yaml
apiVersion: gitops.podcd.io/v1
kind: Host
metadata:
  name: vm-1
spec:
  groups: [web]
  networkOverrides:
    backend:
      subnet: 10.91.0.0/24
      options: {mtu: "1500"}
```

A `Network` may also be a `*.tpl` [template](values.md):

```yaml
# networks/backend.yaml.tpl
apiVersion: gitops.podcd.io/v1
kind: Network
metadata:
  name: backend
spec:
  subnet: '{{ required "values: backendSubnet" .Values.backendSubnet }}'
```

## What podcd will not touch

podcd does not manage a `podcd-*.network` file without podcd's header. A pass refuses the applications on that network with `unit ... exists but is not managed by podcd`, and reconciles the others.

podcd does not recreate a network while an application that is not [managed](../overview.md#ownership) uses it. That covers refused and foreign applications, and extraneous ones with pruning off (once podcd has restored an interrupted update of them). The network stays as it is, and podcd stops nothing on it. podcd also refuses the applications from Git on it (`must be recreated, but refused or foreign application ... uses it`) until that application leaves.

A network Git dropped stays while such an application uses it, and podcd says why:

- If a foreign application uses it, a pruning pass holds it: `Git dropped it, but foreign application ... uses it, so podcd waits until it leaves`.
- Otherwise `podcd plan` lists it as `kept: ... application ... on this host still uses it`.

`podcd plan` shows a held network as `held: <why>`. `podcd status` lists every network the last pass held or kept, with the same reason, whether that pass failed or not.

podcd also holds a network with a container on it that no application of this config owns (no unit, no podcd label, or another agent's). It does so before it stops anything: `container "x" is attached and podcd does not manage it; remove it from the network to continue`. `podcd status` lists the container beside the network, by its ID if podman reports no name.

podcd checks the network again right before it recreates or removes it. For a container attached since the pass began, it holds the network with the same reason, and the pass goes on:

- podcd does not restart an application when it holds every network it would restart it for. If podcd recreated another network of an application before it found this one held, that recreate already stopped the application, so podcd restarts it on its current version. That restart is recovery and leaves the held network as it is. An application that was already down waits until the network is no longer held.
- podcd also holds a network that needs the subnet of a held network Git dropped, and says which network still has the subnet. It also holds a network still to be recreated that an application waiting for a held network uses (`application "x" on it waits for network "y", which is held`).
- If podcd cannot read the host at that point, it holds the network too: `podcd could not verify which containers are attached to it (<error>); podcd tries again on the next pass`. This is not a failed recreate: `degradedRetryInterval` does not apply. `podcd prune` and `podcd remove --all` fail for that network and say `run the command again`. After `podcd teardown --purge-state` on docker, remove the network by hand: podcd has deleted its record.

Limits:

- podcd does not see a container that shares another container's network namespace (`network_mode: container:X`). That container goes down with X.
- A container attached between that check and the removal makes the runtime refuse it. After a refused recreate, the applications on the network restart once. The next pass holds the network.

If the runtime refuses a recreate, the change stays pending. The pass fails with `network ... stays pending`, and the applications joining the network keep their version (`application ... waits for network ...`).

- podcd restores the previous network from its old unit (docker: creates it again from its record) and checks it. Only then does podcd start the applications on it again: `podcd restored the previous network`.
- If podcd cannot restore it, podcd starts nothing on it. The pass says `podcd could not restore the previous network` and `application ... is down`. The next pass has nothing left to stop and creates the network again.
- podcd does not repeat a failed recreate on every pass. While the network exists, podcd holds it and stops nothing on it (`its recreate failed (...)`). podcd tries again once `degradedRetryInterval` has passed, Git changes the network, or `podcd reconcile` runs.

If the runtime refuses a removal, the removal stays pending too, and podcd tries it again on the next pass. The planner compares the subnet the network actually has, not only its unit.

podcd also holds, or leaves alone:

- A network that would be recreated while an application on it runs with no runnable version on disk (its manifest is empty or gone). podcd holds the network and applies that application's update first, on the network as it is. The next pass recreates the network (`runs with no runnable version on disk; its update goes first`).
- A new network that needs the subnet of a network in use, by an application of any class or by a container. podcd never takes that subnet. It holds the new network, and its applications keep their running version (`needs subnet ..., which network ... keeps while ... uses it`). Give the new network another subnet.
- A podman network without a podcd unit in `unitDir`. podcd recognizes its own network via that unit, so this one is not podcd's, even if it carries podcd's `io.podcd.network` label. podcd never removes or recreates it.
- A podcd network whose unit someone deleted by hand. While Git defines the network, podcd adopts it again: the next pass rewrites the unit. Once Git no longer defines it, podcd leaves it alone. Remove it with `podman network rm`.
