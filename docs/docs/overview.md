---
id: overview
title: Overview
---

import OverviewDiagram from '@site/src/components/OverviewDiagram';

<OverviewDiagram />

## Fetch

- The agent fetches the repository set in `agent.yaml` at its `revision` (branch, tag or commit). If the remote is unreachable but a checkout exists, the agent reconciles that commit and reports the repository as offline.
- Every manifest goes into one index. Defining a name twice is an error.
- The agent compiles the index for its host (default: the hostname). See [Configuration model](configuration/model.md), [Values](configuration/values.md).

## Plan and reconcile

For each application of the `Host`, podcd compares what Git wants with what runs:

| Case | Action |
|---|---|
| not on the host | create |
| rendered or played unit differs from disk | update |
| unchanged, unit not active | restart |
| owned by podcd, no longer in Git | delete if `prune` is on (default), else nothing |

[Networks](configuration/networks.md) are compared the same way. Deletes run before creates, so a renamed application frees its host port first.

## Ownership

The whole model in tables: [State and reconciliation model](reconciliation.md).

podcd acts only on an application whose ownership is established. Two things establish it:

- a unit file in `unitDir` whose podcd header mentions the application (docker: its record)
- a valid update marker in `stateDir`, when the application's unit is podcd's or absent

Container labels alone don't count: they don't say which agent created the container. If a marker sits beside a unit without podcd's header, podcd reports it (`recovery pending`) and never adopts the application. The application stays foreign.

| Class | Evidence | Behaviour |
|---|---|---|
| managed | in Git, ownership established, or not on the host yet | reconciled |
| recovering | a valid update marker | podcd restores its previous version first. The marker stays until that is safe. |
| extraneous | ownership established, not in Git | `prune: false`: never touched, and the plan says `not in Git, pruning disabled (extraneous)`. `prune: true`: deleted. |
| foreign | no established ownership | never touched. If Git declares it: `adoption conflict`. |

- An extraneous application that comes back to Git is managed again.
- A foreign application keeps its `adoption conflict` until you remove it by hand or restore its podcd header.
- podcd reports `ownership not verified` when all it finds is container labels, a marker it moved aside as `.bad`, or an unreadable marker with no unit. podcd never prunes or removes such an application. `podcd plan`, `podcd status`, `podcd prune` and `podcd remove` report it.
  - The message lists what is left: the containers with their pod (docker: project), or a marker by its path with the reason podcd cannot use it.
  - podcd restores nothing from such a marker, and the marker may hold the only copy of the previous manifest. Keep what you still need before you delete it.
  - The message does not suggest removing the containers. Another podcd configuration may own them, so find that one first.
- Evidence that disagrees is an `ownership conflict`. podcd refuses the application and reports it. Two cases:
  - a unit file without podcd's header, while containers labelled for that application exist
  - a unit file whose header says one application, while its file name and the containers' labels say another
- An update marker whose unit on disk is neither the one it replaced nor the one it wrote is a `recovery conflict`. podcd keeps the marker and refuses the application. podcd recovers a marker of an earlier podcd (version 1) when the unit on disk is the one it replaced, or when there is no unit.
- podcd recognizes its own network via its `.network` unit in `unitDir` (docker: its record). A network that only carries podcd's label is not podcd's: podcd never removes or recreates it.
- podcd never removes or recreates a network while something it may not stop is on it:
  - an application that is not managed (extraneous, foreign or in conflict)
  - a container that no application of this config owns
  - an application that runs with no runnable version on disk

  `podcd plan` shows such a network as `held`, with the reason. podcd stops nothing on it, and the pass fails. A new network that needs the subnet of a network in use is held the same way. See [Networks](configuration/networks.md#what-podcd-will-not-touch).

## Passes, updates and retries

- Only one pass runs at a time. A file lock keeps the agent loop and `podcd reconcile` from overlapping.
- podcd logs destructive actions before it runs them. The first failure stops the pass. podcd records the failure, along with what the pass refused or held. These failures don't stop the pass:
  - A failed retry of a degraded application.
  - A failed recovery of an interrupted update. podcd does nothing more for that application in this pass; the others go on.
  - A failed restart. The others go on. If Git has another version of the application, podcd applies it in the same pass, unless that version is degraded or waits for a network.
  - A failed network change. The change stays pending. The applications joining that network keep their version; the others go on. If a recreate fails, podcd restores the previous network. It tries the recreate again only after `degradedRetryInterval`, on a change in Git, or on `podcd reconcile`.
- An update stops the old version, then starts the new one. This means a brief downtime, since both versions may need the same host port.

With podman:

- podcd pulls missing images before it stops the old version.
- If the update fails, its start included, podcd restores the old version. It starts it again if it was running.
- If the agent is killed midway, it leaves an update marker beside the manifest. The next pass restores the old version the same way. This also holds for an application Git dropped while pruning is off. If that restore fails, the pass fails, but the other applications' updates still run.
- podcd removes the marker only once the previous version is back as it was (running or stopped), or once a newer version from Git runs. `podcd remove` and a prune delete the marker together with the application. podcd moves a marker it cannot read aside as `.bad`.
- If the previous version does not start again, podcd keeps the marker and retries on the next pass. The marker does not block Git's next version.

With docker:

- podcd pulls images first: the missing ones, and all of them with `imagePullPolicy: Always`.
- A failed update restores the old version and brings it up. It counts toward `retryLimit` as with podman.
- No marker covers an agent killed midway.

Retries:

- podcd tries a rolled-back version again on the retry backoff, `retryLimit` times (default 5). Each try has its own downtime.
- After that, the application is degraded. podcd skips it without failing the pass. It tries it again every `degradedRetryInterval`, when Git changes that application's version, or on `podcd reconcile`.
- Only two things count toward `retryLimit`: an update that itself rolled back, and any failed try of a degraded application. A version restored from a marker does not count.
- `podcd plan` (`! degraded`, JSON `degraded`), `podcd status` and the [metrics](#metrics) show both rolled-back and degraded applications.
- Sometimes no old version can run: the old unit file (docker: its record) is missing, or the manifest is empty. The update's containers have then replaced whatever ran. podcd starts nothing again, and no marker keeps the old version. The error says the application is down. This is not a rollback: it never counts toward `retryLimit` and never degrades the application. It fails the pass, and podcd retries on the retry backoff.
- After a failed pass, podcd waits `retryInterval` and tries again. The wait doubles after each further failure, up to `maxRetryInterval`. After a success, podcd goes back to `interval`.
- `jitter` adds a random delay to `interval`, so a fleet does not hit Git in lockstep.
- `imagePrune` (off by default, e.g. `24h`): after a successful pass, podcd removes images no container uses (`podman image prune --all`).

## Agents per host

Run one agent per user; separating agents by user is strongly encouraged. Rootless podman keeps each user's containers, networks, Quadlet units and systemd user services apart, so agents of different users never see each other.

| Setup | Support |
|---|---|
| One agent per host | Supported |
| Several agents on one host, each under its own user | Supported |
| Several agents under one user | Not officially supported |

To add an agent to a host, give it its own user:

```bash
curl -fsSLO https://github.com/podcd/podcd/releases/latest/download/bootstrap.sh &&
  sudo bash bootstrap.sh \
  --user podcd-b \
  --revision main \
  --repo-url git@github.com:you/gitops-b.git
```

- Each user needs its own subordinate ID range: check that the ranges in `/etc/subuid` and `/etc/subgid` don't overlap.
- Host ports are shared: publish each `hostPort` from one agent only.
- With metrics on, give each agent its own `metricsAddress`.
- Docker: a rootful daemon serves every user, so run one agent per daemon. For more agents, run a rootless daemon per user and set `DOCKER_HOST` in each agent's `agent.env`.

Several agents under one user share one systemd user manager and one Quadlet folder, so their units can collide, and each sees the other's containers. Labels alone never establish ownership, so an agent with its own `unitDir` and `stateDir` doesn't prune or remove the other's applications, but it reports them as `ownership not verified` on every pass.

## State

`~/.local/state/podcd/state.json`: host identity, last revisions, last success and failure, per-application history. It holds metadata only and is safe to delete. `podcd status` reads it offline.

The agent's files, under its user's home:

```text
~/.config/podcd/agent.yaml          agent config
~/.config/podcd/agent.env           secrets
~/.config/containers/systemd/       Quadlet units podcd wrote
~/.local/state/podcd/               checkouts, played manifests, state.json
```

## Metrics

`metricsEnabled: true` serves `GET /metrics` on `metricsAddress` (default `127.0.0.1:9464`) in the Prometheus text format, rendered from `state.json` on every scrape.

| Metric | Meaning |
|---|---|
| `podcd_info{version,host}` | always 1; agent version and host |
| `podcd_last_attempt_timestamp_seconds` | start of the last reconcile, successful or not; 0 if never |
| `podcd_last_success_timestamp_seconds` | start of the last successful reconcile; 0 if never, so an age alert fires on a host that never succeeded |
| `podcd_consecutive_failures` | failed reconciles since the last success |
| `podcd_repository_info{repository,target_revision,last_attempt_revision,last_success_revision}` | always 1; see [Revisions](#revisions) |
| `podcd_repository_behind{repository}` | 1 if the host does not run the commit the last reconcile tried to deploy, or an application is out of sync |
| `podcd_repository_offline{repository}` | 1 if the last reconcile used the commit on disk because the remote was unreachable |
| `podcd_application_healthy{application}` | 1 if the application's last health check passed |
| `podcd_application_out_of_sync{application,reason}` | 1 while the application does not run Git's version, per reason. `rolled_back`: its update failed, the previous version runs again |
| `podcd_application_degraded{application}` | 1 once that version used up `retryLimit` |

podcd retries a degraded application every `degradedRetryInterval` (default `1h`). With `0s` it never does, like Argo CD.

The agent binds the port once, at start. If that fails, the agent logs the error and reconciles without metrics. Free the port, then restart the agent.

:::warning
The endpoint has no authentication. It exposes the host name, the version and every application. Keep it on loopback, and bind another address only on a network you trust.
:::

- Containerized agent (`examples/quadlet`): it has its own loopback. Set `metricsAddress: 0.0.0.0:9464` and publish it with `PublishPort=127.0.0.1:9464:9464`.
- Scraper in a container (e.g. Grafana Alloy deployed by podcd): give its pod `hostNetwork: true` to reach the loopback address. The pod then shares the host's network namespace: it reaches every host port and its own ports open on the host. Use it only for a scraper you trust. The host's `podPolicy` must allow it: set `allowHostNetwork: true` in `agent.yaml`.

```hcl
prometheus.scrape "podcd" {
  targets    = [{"__address__" = "127.0.0.1:9464"}]
  forward_to = [prometheus.remote_write.default.receiver] // or otelcol.receiver.prometheus for OTLP
}
```

Alerts:

```promql
time() - podcd_last_success_timestamp_seconds > 900   # stuck, failing or gone; keep above interval
podcd_consecutive_failures > 3
podcd_repository_behind == 1                          # for 30m: a commit does not land
podcd_application_healthy == 0
podcd_application_degraded == 1                       # retries used up, the previous version runs
podcd_repository_offline == 1                         # for longer than an outage you tolerate
```

## Revisions

Per repository, in `state.json` and `podcd_repository_info`:

| Term | Meaning |
|---|---|
| `target_revision` | branch, tag or commit set in `repository.revision` in agent.yaml |
| `last_attempt_revision` | commit the target resolved to on the last reconcile: what podcd tried to deploy (`lastAttempt.revisions`) |
| `last_success_revision` | commit of the last successful reconcile, applied and healthy: what the host runs (`lastSuccess.revisions`) |

`podcd_repository_behind` is 1 while the last attempt and the last success differ: a newer commit has not reconciled successfully yet. It is also 1 while an application is out of sync. A pass that skips a degraded application still succeeds, so `last_success_revision` then points at a commit that application does not run.

- While the remote is unreachable, podcd compares against the commit on disk. Check `podcd_repository_offline` too.
- `podcd_repository_behind` reads 0 when the last pass failed before the commit was known, e.g. on an authentication error.
