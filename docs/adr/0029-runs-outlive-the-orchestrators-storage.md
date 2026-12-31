# 0029: Runs outlive the orchestrator's storage

- Status: Accepted
- Date: 2026-12-30
- Amends: [0010](0010-sqlite-orchestrator.md), [0017](0017-a-dispatcher-reads-its-own-answers-from-the-footprint.md)

## Context

The orchestrator's guarantees were its volume's (ADR 0010). Lose the volume, and every open run goes with it: its dispatchers are told of a run that does not exist, nobody cleans up, and what the run created stays in every team's stores.

Some clusters give a service nothing but its pod's own disk, which goes with the pod: a node drained, an upgrade, an eviction. Others restore a volume from a backup, which is older than what the orchestrator had answered for. Neither should leave test data behind.

What a run has to be cleaned up from is small. Its identities may be millions, but they are generated: a stream is a pure function of its definition, the fixtures, a seed and the start of the run's window (ADR 0004). What cannot be generated is what a suite declared by hand, which is usually little. The dispatchers' own declarations are pure functions of the footprint (ADR 0003), so they can declare them again.

## Decision

**With a record key, the orchestrator issues every run's record, and those who take part in the run keep it for it.** `--record-key` turns this on. Without it, nothing here applies, and the orchestrator is as durable as its volume.

### The record

- **It holds what the run is**: its id, group, state and window; its dispatchers; its streams, each with its definition, the fixture factory's specs it is generated from, and where its identities were declared. Identities declared by hand are in it as they are, up to 1 MiB packed, and so are those of a stream the orchestrator cannot generate. Past that it holds how many there were, and where, and of such a stream the digests of its files and of its first identities.
- **It is sealed** with AES-256-GCM, under a key derived from the record key and bound to the run's id. Whoever keeps it can neither read nor change it.
- **It has a number**, which moves when the run's record does: a stream added, identities declared by hand, a transition.
- **A stream is in it before its first identity is declared.** Dispatchers prepare while a large stream is still being declared, and what their hooks write by then has to be found again. If the orchestrator is lost in the middle, it declares the whole stream.
- **The suite and every dispatcher instance on the run keep the latest**, in memory. The suite also writes it to a file until the run closes.
- **No hook sees an identity before its dispatcher holds the record that covers it.** Each page of the footprint names that record's number. A dispatcher that cannot read the record prepares nothing until it can.
- **The gate waits for it.** An instance's `prepared` counts only once it holds the run's record as it is. Before a run's traffic can flow, every required dispatcher can give the run back.

### A loss is noticed

- **Every response carries the orchestrator's start** (`Stormbreaker-Start`), new each time its process starts. An id kept in the database would not do: a database restored from a backup has the same one.
- **A dispatcher that sees another start** registers and joins its groups at once, reads the event feed from its beginning, and forgets which rounds it had settled. It hands back the record of each run it is on. `404` is no longer the end of a run it holds the record of.
- **A suite that sees another start, or a `404`,** hands its record back, and then says again everything it said since: the record may be a moment older than the last declaration. Traffic already under way goes on.
- **`prepared` and `completed` name the start they were settled under**, and are refused under another (`409`). What an instance declared to the last orchestrator may not be there any more.

### A run is put together again

- **A record only adds, and only moves the run forward.** Records come back in any order, any number of times, from any number of holders.
- **The orchestrator declares the streams' identities itself**, from their definitions. It checked that it can when the suite declared them, by generating the first of them and comparing.
- **Then every instance runs its prepare rounds again**, and the run's cleanup waits until each has settled. Its state goes on moving forward meanwhile. The run says it is `restoring`, and from then on that it was `restored`.
- **A run stays open for what it came back without.** An unreachable instance holds an ordinary run up no more (ADR 0012), but here what it had declared is lost: closing the run would strand it. So an instance that is not back within the readiness timeout is `awaited`: the others clean up, and the run stays in cleanup. When the instance's lease is live again, every instance runs its prepare rounds again, and then cleans up again. The cleanup deadline (ADR 0023) bounds the wait, and the cleanup hold (ADR 0015) keeps it from holding other runs up.
- **A stream only its project can generate is waited for the same way.** The run names it, as `missing`, with its seed, its batch and its digests. `axx stormbreaker restore`, a command of the stormbreaker-core pack, runs in the project, where the functions its fixtures call are compiled in. It compares the files, the first identities and how many there are, and only then declares the stream, as the suite did.
- **What is declared again after it was removed counts as there again.** Rounds that run after a cleanup go back and forth in a way no others do, so there a statement is only a repetition if its reporter has not said the opposite since.
- **Every open run goes through this at every start**, a lost database or not: the orchestrator cannot tell an older copy from its own. Where nothing is missing, it takes a round in which nobody declares anything new.
- **New runs wait one lease after a start.** Whoever holds a run the orchestrator lost is handing it back, and no other may open on the same dispatchers before it is there.
- **What nobody gives back is said.** A run that closes without identities the record only counted is `unfinished`, and its journal says how many there were, and where.

### A pod's own disk

`--store-limit` is the most the database may take. A pod's disk shows its node's free space, not the pod's share, so the reserve (ADR 0016) never held: the node would evict the pod first.

## Consequences

| | The orchestrator starts again | It starts on an older copy, or on nothing |
|---|---|---|
| The suite is there | the run carries on | the run carries on: the suite says everything again |
| The suite is gone | the run is abandoned after its lease, and cleaned up | the same, from a dispatcher's record |
| The suite and every dispatcher on the run are gone too | the same, once the dispatchers are back | **the run is lost**, until `stormbreaker runs restore` gives it back from the file its suite wrote |

- **History is lost with the storage**: closed runs, and an open run's journal until then. Each suite's report has its run's journal.
- **A stream that calls a team's own Go functions cannot be generated by the orchestrator**, which does not have them. While the suite lives it declares the stream again. After it, what does not fit the record needs someone to run `axx stormbreaker restore`, at the commit the suite ran at, before the cleanup deadline. The suite's log says so when it declares such a stream, and so does the run's journal.
- **A replica that scaled away during a run whose storage is then lost keeps the run open** until the cleanup deadline, as nothing tells it from one that will be back. It holds no other run up, and the run ends `unfinished`, naming it.
- **A dispatcher too old to keep records is refused** (`422`) by an orchestrator with a record key. Upgrade the dispatchers, then set the key.
- **A dispatcher's hooks may run in an order they never did**: a prepare round while traffic flows, or after some of the run is cleaned up. `Run.Restored` tells a hook that writes to its store to write only what is not there.
- **What a dispatcher reported removed is forgotten with the footprint.** Its next cleanup goes over all of it again, and finds it gone. One that tells a record it removed from one that never arrived (ADR 0017) can no longer do so after a loss in the middle of its cleanup: it reports clean-by for records it had removed, which is weaker, and still true.
- **The orchestrator generates from files a suite sent it**, beside its own secrets. axx's fixture expressions reach no environment, file or process, and a test holds them to it. What is generated leaves the disk reserve alone.
- **The record key is part of the environment.** Records sealed with one key do not open with another: change it when no run is open.
- The HTTP contract gains the start header, `GET` and `PUT /runs/{id}/record`, `PUT /runs/{id}/streams/{stream}/source`, two events, and fields. Clients that ignore them work as before with an orchestrator that has no record key.

Evidence: `TestALostStoreLeavesNothingBehind` loses the database at each of eight points of a run, whole or back to an older copy, with the suite alive or gone, and a dispatcher restarting at the same moment or not. `TestAStoreLostAtAnyMomentLeavesNothingBehind` loses it at random moments. Both pass only if the teams' stores end up empty and no other run opened in between. `TestAProjectBringsBackTheStreamOnlyItCanGenerate` and `TestADispatcherThatComesBackLateStillCleansUp` hold what comes back late to the same. `TestRestoreAtScale` has a run of 60 million identities whole again in 53 seconds on 4 cores, from a record of 769 bytes. In the lab on kind (`examples/lab/scripts/up.sh --ephemeral`), the acceptance suite passes while the orchestrator's pod is deleted in the middle of a run's traffic and again in its cleanup (`lose.sh traffic cleanup`). With the suite killed at the same moment as the pod, both teams' stores were empty 67 seconds later.

## Alternatives

**Wait for the missing before anyone cleans up.** Simpler, but one dispatcher that never returns would keep every team's data in place for a day.

**The suite sends its identities to the record in full.** Every dispatcher keeps the record in memory, and a run's identities may be gigabytes.

**The orchestrator runs the project's functions**, from a plugin or a sandbox. It would run code any suite sends it, beside its own secrets.

**Dispatchers keep their own state on disk.** Every team would need a volume, to be spared the orchestrator's. A dispatcher has no storage of its own by design (ADR 0017).

**The suite reopens the run.** Only while it lives, and a suite's CI job is as easily gone as a pod. Reopened before its dispatchers are back, the run would not have them on it, and they would never clean up.

**The record in the clear.** It names a run's identities and its team's fixtures, and it passes through every team on the run. Unsealed, anyone could also hand back a run that never was, and have every team delete what it names.

**Only a copy in a bucket.** Litestream streams the database to one, and `TestLitestreamCopiesARunningOrchestrator` holds the two to working together. A copy is about a second behind, though, and a run whose last second is missing leaves test data behind as surely as a lost one. With records, a copy adds what they do not hold: history.

**Only a store that is never lost.** Postgres, or a volume, is still the better choice where there is one, and comes in its own ADR. This is for where there is not, and for the backup that is a minute old.
