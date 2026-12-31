---
title: Deploy the orchestrator
description: Run one orchestrator per shared environment, with its database on a volume or on storage that can be lost, and a credential for each team.
---

The orchestrator is the one stormbreaker service every environment needs. It holds:

- the registry of dispatchers;
- each run's readiness gate, footprint and journal;
- the notifications it sends.

It is small: SQLite, one replica.

## Run it

With the [`stormbreaker` command](/guides/install/#the-command):

```sh
stormbreaker orchestrator serve --addr :8080 --db /data/orchestrator.db --token "$TOKEN"
```

Or [the image](/guides/install/#the-images), `ghcr.io/nimbusxr/stormbreaker-orchestrator`, which serves on 8080 and keeps its database in `/data`. In Kubernetes:

- **Run one replica, with the `Recreate` strategy.** One database means one writer.
- **Give it a persistent volume sized to its runs** ([below](#size-its-volume)), if the cluster has one to give. It stores identities and where they are, never payloads. If not, its pod's own disk will do, [with a record key](#on-storage-that-can-be-lost).
- **Expose it to the suites and to the dispatchers.** It reaches the dispatchers at the callback URLs they register.

The lab's manifests are a starting point: `examples/lab/k8s/orchestrator.yaml` with a volume, `examples/lab/k8s/ephemeral/orchestrator.yaml` without.

## Settings

Every flag has an environment variable:

| Flag | Variable | Default | What it is |
|---|---|---|---|
| `--addr` | `STORMBREAKER_ADDR` | `:8080` | where it listens |
| `--db` | `STORMBREAKER_DB` | `orchestrator.db` | its SQLite database |
| `--token` | `STORMBREAKER_TOKEN` | none | a bearer token with every grant: a lab's, or a team's on its own |
| `--principals` | `STORMBREAKER_PRINCIPALS` | none | a file of credentials, each with its grants ([below](#a-credential-per-team)) |
| `--lease` | `STORMBREAKER_LEASE` | `30s` | how long a run's or a dispatcher's lease lasts unrenewed |
| `--readiness-timeout` | `STORMBREAKER_READINESS_TIMEOUT` | `120s` | how long required dispatchers have to prepare |
| `--stale-after` | `STORMBREAKER_STALE_AFTER` | `30s` | how long a required dispatcher may stay silent while preparing |
| `--retention` | `STORMBREAKER_RETENTION` | `336h` | how long closed runs are kept |
| `--cleanup-hold` | `STORMBREAKER_CLEANUP_HOLD` | `15m` | how long a run in cleanup keeps holding its group's dispatchers before other runs may open beside it |
| `--cleanup-deadline` | `STORMBREAKER_CLEANUP_DEADLINE` | `24h` | how long a run may stay in cleanup before it closes unfinished, naming the instances that never completed |
| `--footprint-retention` | `STORMBREAKER_FOOTPRINT_RETENTION` | `72h` | how long a run that left something behind keeps its identities, unless a dispatcher that comes back cleans up first. A run that left nothing drops them as it closes; every journal stays for `--retention` |
| `--disk-reserve` | `STORMBREAKER_DISK_RESERVE` | `1GiB` | the room it keeps on its volume: below it, no new runs or declarations (`0` keeps none). With `--store-limit`, a tenth of the limit if that is less |
| `--store-limit` | `STORMBREAKER_STORE_LIMIT` | none | the most its database may take, where its volume does not say: a pod's own disk |
| `--record-key` | `STORMBREAKER_RECORD_KEY` | none | a secret of at least 32 characters that seals the runs' records, so runs survive the loss of the database ([below](#on-storage-that-can-be-lost)) |

Size `--readiness-timeout` to your largest run: sixty million identities took under 2.5 minutes on 2 CPUs ([scale](/explanations/scale/#sizing)). Give it credentials: without any, anyone who can reach it can use its API, and it says so in its log.

## A credential per team

One `--token` grants everything: fine for a lab, or one team on its own. Once several teams share the environment, give each its own credential in a principals file, mounted from a secret:

```yaml title="principals.yaml"
principals:
  - name: platform
    token-sha256: 5f2c…   # printf %s "$TOKEN" | sha256sum
    admin: true           # everything, groups included
  - name: delivery-ci
    token-sha256: 9b71…
    suites: [delivery]    # opens runs in delivery, and acts as their suite
  - name: parcels-team
    token-sha256: 0d4e…
    dispatchers: [parcels] # registers, joins groups and reports as parcels
  - name: ui
    token-sha256: 3c1a…
    read-only: true        # reads, and nothing else: the UI's
```

The file holds each token's SHA-256, never the token. A request outside its principal's grants is refused with `403`, naming what it lacks; reads are every principal's. A dispatcher's name belongs to one team: registering it as another team while it has live instances is refused with `409`, whatever the token. See [ADR 0019](https://github.com/nimbusxr/stormbreaker/blob/main/docs/adr/0019-each-team-has-its-own-credentials.md).

## Size its volume

What grows is the footprint: about 40 bytes for each claim ([ADR 0016](https://github.com/nimbusxr/stormbreaker/blob/main/docs/adr/0016-the-orchestrators-store-is-sized-reserved-and-pruned.md)). A run's claims are its identities times the statements made about each: the suite's declaration, each team's derived declaration, and each removal.

| A run of, with one team deriving | Claims | On disk |
|---|---|---|
| 1 million parcels | 3 million | 120 MB |
| 60 million parcels | 180 million | 7.2 GB |
| 1 billion parcels | 3 billion | 119 GB |

How long it keeps them depends on how the run closed:

| When a run closes | Its identities | The run and its journal |
|---|---|---|
| everything was cleaned up, or expires by itself (`clean-by`) | dropped at once | kept for 14 days (`--retention`) |
| something was left behind | kept for 72 hours (`--footprint-retention`), or until a dispatcher that comes back has cleaned up | kept for 14 days |

So size it for the runs that are **open at the same time**, however often they run. What stays of a smoke run is 4 to 8 KB. With one team deriving:

| Open at once, in all | Volume or disk, at least | `--store-limit` |
|---|---|---|
| 10 million parcels | 2 GiB | `1800MiB` |
| 60 million parcels | 10 GiB | `9GiB` |

Each further team that derives a record for every parcel adds about two thirds more. The sizes include the write-ahead log, which reaches half a gigabyte at full load, and the reserve, which is a tenth of the limit; without a limit it is 1 GiB, so a small volume wants one too.

A run that left something behind holds its room for up to 72 hours, and a large one can keep the next out until then. Leave room for both, or shorten `--footprint-retention`.

**Below the reserve, it takes no new runs and no declarations**, and answers `507`. Removals, statuses and closing always go through, so cleanup is never what a full disk stops. Alert before it gets there: on `stormbreaker_volume_free_bytes` against `stormbreaker_volume_reserve_bytes`.

**Back it up** with SQLite's online backup, or by streaming its write-ahead log [to a bucket](#keep-a-copy-in-a-bucket). Copying the file under a running orchestrator is not a backup.

## On storage that can be lost

On its pod's own disk, the database goes with the pod: at every upgrade, drained node or eviction. A volume restored from a backup is older than what the orchestrator had answered for. Give it a record key, and its open runs survive both:

```yaml
env:
  - name: STORMBREAKER_RECORD_KEY
    valueFrom: {secretKeyRef: {name: orchestrator, key: record-key}} # openssl rand -hex 32
  - {name: STORMBREAKER_STORE_LIMIT, value: 9GiB}                    # below the volume's sizeLimit
volumes:
  - name: data
    emptyDir: {sizeLimit: 10Gi}
```

Each run's suite and dispatchers then keep the run's **record**, sealed with the key: what it takes to put the run together again. No traffic flows until every required dispatcher holds it. When the orchestrator comes back without the run, they hand the record back, and it carries on: it generates the run's identities from their streams again, has every dispatcher declare again, and only then lets the run's cleanup go on. A run of 60 million identities was whole again in 53 seconds on 4 cores, from a record of 769 bytes.

| | On a volume | On a pod's disk, with a record key |
|---|---|---|
| Open runs, when the pod is replaced | carry on | carry on |
| Closed runs and their journals | kept | lost; each suite's report has its run's journal |
| New runs, after a start | at once | after one `--lease` (30 s), while the runs it lost come back |
| What can lose a run | losing the volume | losing the orchestrator, the run's suite and every dispatcher on it, all at once |

**A dispatcher that is slow to come back is waited for.** The others clean up after two minutes without it, and the run stays open: when it is back, however much later, it declares again what it had and cleans it up. That lasts until the cleanup deadline (`--cleanup-deadline`, 24 h), and after `--cleanup-hold` other runs may open meanwhile.

**If they do all go at once**, the run's suite left its record in `.axx/stormbreaker`, beside its `axx.yaml`. Keep that directory when a CI job fails. Once the dispatchers are back, the run is cleaned up from it:

```sh
stormbreaker runs restore .axx/stormbreaker/run-1f3a9c20.record.json
```

Know this before you rely on it:

- **Set the key once every dispatcher is upgraded.** With a record key, the orchestrator refuses a dispatcher too old to keep records.
- **Keep the key.** Records sealed with another do not open. Change it when no run is open.
- **Set `--store-limit` below the disk's limit** ([how much](#size-its-volume)). A pod's disk looks as large as its node's, and the node evicts a pod that takes more than its share. With a record key and no limit, the orchestrator warns in its log as it starts.
- **Streams that call your own Go functions** take one step of yours if their suite is gone too ([below](#a-stream-that-calls-your-own-go-functions)).

A record key does no harm on a volume, where it covers the volume's loss and a restored backup. See [ADR 0029](https://github.com/nimbusxr/stormbreaker/blob/main/docs/adr/0029-runs-outlive-the-orchestrators-storage.md).

### A stream that calls your own Go functions

The orchestrator does not have the functions, so it cannot generate such a stream again. While the run's suite is there, the suite declares it again itself. A stream of a few tens of thousands of identities comes back either way, as they fit in the run's record.

A larger one, whose suite is gone, only its project can generate. The run cleans up everything else and stays open for it, and its journal says what to run:

```sh
axx stormbreaker restore run-1f3a9c20
```

Run it in the test project, **at the commit the suite ran at**, within the cleanup deadline. It generates the stream with the project's own functions, checks that it is the one the suite declared, and declares it; the dispatchers then clean up after it. If the files, or what the functions return, have changed since, it says so and declares nothing.

If the orchestrator does not have the run at all, give the command the run's record file in place of its id. It does what `stormbreaker runs restore` does first.

If nobody runs it in time, the run closes `unfinished`, and its journal says how many identities were left, and where.

### Keep a copy in a bucket

With a bucket, a pod's disk keeps its history too. [Litestream](https://litestream.io) runs beside the orchestrator and streams its database there about once a second. When a pod starts with an empty disk, an init container restores the copy first:

```yaml
initContainers:
  - name: restore
    image: litestream/litestream:0.5.21
    args: [restore, -if-db-not-exists, -if-replica-exists, /data/orchestrator.db]
    securityContext: {runAsUser: 1001, runAsGroup: 0} # the orchestrator's: it writes what this restores
    volumeMounts:
      - {name: data, mountPath: /data}
      - {name: litestream, mountPath: /etc/litestream.yml, subPath: litestream.yml}
containers:
  - name: litestream # beside the orchestrator
    image: litestream/litestream:0.5.21
    args: [replicate]
    securityContext: {runAsUser: 1001, runAsGroup: 0}
    volumeMounts:
      - {name: data, mountPath: /data}
      - {name: litestream, mountPath: /etc/litestream.yml, subPath: litestream.yml}
```

Both need the bucket's credentials: `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from a secret, or the pod's own identity.

```yaml title="litestream.yml"
dbs:
  - path: /data/orchestrator.db
    replica:
      url: s3://your-bucket/orchestrator
```

For a store that speaks S3 and is not AWS's, add its `endpoint` beside the `url`, and `force-path-style: true` if it does not name buckets in its host.

**Set a record key as well.** The copy is a second or two behind: what the orchestrator answered for in that time is not in it. The runs' records bring it back.

Tested with Litestream 0.5.21 and an S3 bucket in [floci](https://floci.io), an emulator, under 440 reports of 5,000 identities a second. Killed at full load, the copy was whole and missed the last 1.8 seconds. In the lab, with the manifest above, the pod was deleted between runs and in the middle of one: every finished run was still there, and nothing was left behind. While Litestream copies:

- the orchestrator takes a quarter to a third fewer reports at full load, and its slowest write took about a second;
- the write-ahead log reached 485 MB. It counts toward `--store-limit`, and Litestream's own files beside the database do not: leave room for them between that limit and the disk's.

## Watch it

`GET /metrics` gives its metrics in Prometheus's text format, as counts without names. Alert on:

- `stormbreaker_runs_cleanup_past_hold` above zero: a cleanup has not verified;
- `stormbreaker_runs_unfinished` growing: a cleanup ran past its deadline, and its journal says who did not finish;
- `stormbreaker_notifications{status="exhausted"}` growing: notifications are not reaching an instance, which stays on its runs only while it still reports through the event feed;
- `stormbreaker_dispatcher_instances{lease="lapsed"}` growing: registrations that went away;
- `stormbreaker_runs_awaiting` above zero for more than a few minutes: a run that was put together again waits for a dispatcher to come back, or for [its project to generate a stream](#a-stream-that-calls-your-own-go-functions), and its journal says which;
- `stormbreaker_runs_restoring` above zero for longer than a cleanup takes: a dispatcher of a run being put together again is blocked, or its `Prepare` fails;
- `stormbreaker_volume_free_bytes` nearing `stormbreaker_volume_reserve_bytes`;
- `rate(stormbreaker_writer_busy_seconds_total[5m])` above 0.7: its one writer is busy 70% of the time and requests start to queue for it. Add CPU or faster storage ([scale](/explanations/scale/#what-limits-it)).

## Its contract

It serves its own OpenAPI document at `/openapi.yaml`, `/healthz` for probes, and `/metrics`. The [reference](/references/orchestrator-api/) summarizes the API, and the notifications it sends are in the document's `webhooks`.
