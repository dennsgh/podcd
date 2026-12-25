---
id: reconciliation
title: State and reconciliation model
---

What podcd does in one pass with everything it finds on a host. More detail: [Overview](overview.md#ownership), [Networks](configuration/networks.md#what-podcd-will-not-touch), [CLI](reference/cli.md).

## A pass

1. Fetch the repository and compile the configuration for this host.
2. Inspect the host: units in `unitDir`, update markers in `stateDir`, containers and networks.
3. Sort every application and network into a class (below).
4. Plan: compare desired with actual for each application and network.
5. Apply, in this order: application deletes, network deletes, network creates and recreates, restarts, updates, creates. A network that an update moves an application off is deleted last.
6. Check health and record the pass in `state.json`.

Only one pass runs at a time. A file lock keeps the agent loop and `podcd reconcile` from overlapping.

A failed pass makes `podcd reconcile` exit non-zero and shows as the last attempt in `podcd status`. podcd retries after `retryInterval`. The wait doubles after each further failure, up to `maxRetryInterval`.

## Ownership

podcd touches an application only when it recognizes the application as its own. It goes by its own files:

| Evidence | Counts as podcd's own |
|---|---|
| A unit file in this config's `unitDir` whose podcd header mentions the application (docker: its record in `stateDir`) | yes |
| A valid update marker in this config's `stateDir`, with podcd's unit or no unit | yes |
| Container labels | no: labels don't say which config created the container |

podcd recognizes its own network via its `.network` unit in `unitDir` (docker: its record). A network with podcd's label but no unit is foreign.

## Classes

| Class | What it is | In a pass |
|---|---|---|
| managed | in Git; podcd's own, or not on the host yet | reconciled |
| recovering | has a valid update marker | previous version restored first, then reconciled |
| extraneous | podcd's own, not in Git | `prune: true`: deleted. `prune: false`: left alone and listed; an interrupted update of it is restored first |
| foreign | podcd doesn't recognize it as its own | never touched |

## Refused and left alone

| Reported as | When | podcd | You |
|---|---|---|---|
| `ownership not verified` | only container labels; or, with no unit, an unreadable marker or one moved aside as `.bad` | never pruned or removed, not even by `prune: true`, `remove --all` or `teardown`; listed with what is left | containers: find the config that owns them before removing anything. Marker: save what you need, then delete it |
| `adoption conflict` | Git has an application podcd doesn't recognize as its own | application refused; Git's version is not applied over it | a unit without podcd's header: remove it, or restore the header. Only container labels: find the config that owns them |
| `ownership conflict` | a unit file has no podcd header, but containers labelled for that application exist; or a unit's header says one application while its file name and the containers' labels say another | application refused | fix or remove the unit by hand |
| `recovery conflict` | the unit on disk is neither the one the marker replaced nor the one it wrote | marker kept, application refused | restore one of the two units, or delete the marker |
| `recovery pending` | an application with an update marker is refused | marker kept, nothing restored | fix the refusal; the previous version is then restored |

## Failures

| Failure | This application | The others | Pass |
|---|---|---|---|
| compile: template, YAML or spec error | unchanged | unchanged | fails before the plan |
| refused: a Secret unavailable, pod policy, unit conflict, ownership | left as it is | reconciled | fails, with the refusal |
| image pull or staging fails | keeps running its current version; no try counted | not reached this pass | fails |
| update fails after the stop | previous version restored, running or stopped as it was; one try counted | not reached this pass | fails |
| rollback of a failed update fails | down; the error says `restoring the previous version` | not reached this pass | fails |
| create fails | not running | not reached this pass | fails |
| delete fails | as the failed command left it | not reached this pass | fails |
| retry of a degraded application fails | stays degraded; one more try counted | reconciled | fails |
| restore from an update marker fails | as the interrupted update left it (usually stopped); marker kept, tried again next pass | reconciled | fails |
| restart fails | as the failed restart left it; if Git has another version, podcd applies it in the same pass, unless it is degraded or waits for a network | reconciled | fails, unless Git's version then runs |
| network change fails | applications joining that network keep their current version | applications the recreate stopped restart on the version on disk, or stay down if the previous network is lost; the rest are reconciled | fails |
| unhealthy after the pass | stays on the new version, unhealthy | reconciled | fails |

podcd checks health only when the pass reaches every application and no network change failed. In the rows where the others are not reached, and in the network row, health is not checked that pass. An error that ends the pass also names the network changes that failed before it.

## Retry and degraded

1. podcd rolls back a failed update and tries it again on the retry backoff. Each try costs a short downtime.
2. A try counts when the update failed and the previous version was restored. Once an application is degraded, every failed retry counts.
3. After the first failure plus `retryLimit` more tries (default 5), the application is **degraded**: podcd skips Git's version and keeps the previous one. Skipping it doesn't fail the pass.
4. podcd tries a degraded application again:
   - every `degradedRetryInterval` (`0s`: never)
   - when Git changes that application's version
   - when you run `podcd reconcile` (the manual retry)

Not counted: a failure before the stop (image pull, staging), a first create, a failed restore from a marker, an update with no runnable version on disk, a rollback that itself fails, and a cancelled apply. These fail the pass, and podcd retries them on the backoff.

`podcd plan` (`! degraded`), `podcd status` and the metrics show degraded applications.

## Update marker

podman only. podcd writes the marker next to the manifest while an update runs, so an agent killed midway can restore the previous version. A valid marker is readable, written by this podcd, and holds a unit and a non-empty manifest.

| Marker | What podcd does |
|---|---|
| valid; previous version restored as it was (running or stopped) | deletes the marker, then applies Git's version; for an application not in Git, nothing more |
| valid; files can't be restored | recovery error: marker kept, tried again next pass; the application's other actions skipped |
| valid; previous version restored but doesn't start | marker kept; applies Git's current version in the same pass; a recovery error only if that fails too |
| unit on disk matches neither side | `recovery conflict` |
| unreadable, with a unit | moves it aside as `.bad` and applies Git's version with a warning; the `.bad` file stays until the next update or removal of that application |
| unreadable, no unit | leaves it in place, reported as `ownership not verified`; nothing restored |

podcd deletes the marker once the previous version is back as it was, or a newer version from Git runs. `podcd remove` and pruning delete it along with the application.

A `.bad` marker may hold the only copy of the previous manifest. Copy what you need from it before that application's next update or removal.

## Network holds

podcd doesn't remove or recreate a held or kept network, and stops nothing on it. `podcd plan` shows `held: <why>` or `kept: <why>`; `podcd status` lists every network the last pass held or kept. A held network fails the pass; a kept one doesn't.

Held:

| Why | Until |
|---|---|
| Git changes it so it must be recreated, and a refused or foreign application uses it, or an extraneous one with `prune: false` | that application is no longer refused, or is removed or moved off the network |
| it must be recreated, and a container that no application of this config owns is attached | you detach the container |
| it must be recreated or removed, and podcd can't verify which containers are attached right before | the next pass that can; `degradedRetryInterval` doesn't apply |
| it must be recreated, and an application on it waits for another held network | that other network is no longer held |
| it must be recreated, and an application with no runnable version on disk uses it | that application's update has run; the next pass recreates the network |
| a new network needs a subnet that a network Git dropped still has, and an application or container still uses the old one | you give the new network another subnet, or everything leaves the old network |
| its recreate failed and the previous network was restored | `degradedRetryInterval` (`0s`: never), a change to that network in Git, or `podcd reconcile` |
| Git dropped it, `prune: true`, and a foreign application or a container that isn't podcd's is on it | they are removed or moved off the network |

Kept:

| Why | Until |
|---|---|
| Git dropped it, and an application that is refused, degraded or waiting for another network uses it, or with `prune: false` a foreign one: `application X on this host still uses it` | that application is no longer refused or degraded, its update has run, or it is removed or moved off the network |
| Git dropped it, `prune: false`, and none of those uses it (applications podcd manages, extraneous ones and attached containers included): `no longer needed by anything in Git, but pruning is disabled` | `prune: true`, or `podcd prune` |

A network that has Git's version but is missing or whose service is down is not recreated: podcd starts it, and no container holds that.

podcd checks the attached containers when the pass begins, and again right before it recreates or removes a network. A container attached in between holds the network with the same reason. One attached after the second check makes the runtime refuse the operation. After a refused recreate, the applications on the network restart once. The next pass holds the network.

If a recreate fails, podcd restores the previous network and restarts what ran on it. If the previous network can't be restored, podcd starts nothing on it and the pass reports which applications are down; the next pass creates the network again.

## Known limits

| Limit | Issue |
|---|---|
| podcd doesn't see a container that shares another container's network namespace (`network_mode: container:X`) | [#85](https://github.com/podcd/podcd/issues/85) |
| No end-to-end test fails a network recreate on real podman and docker | [#84](https://github.com/podcd/podcd/issues/84) |
