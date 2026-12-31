# 0030: A run keeps its identities only while something needs them

- Status: Accepted
- Date: 2026-12-30
- Amends: [0016](0016-the-orchestrators-store-is-sized-reserved-and-pruned.md), [0023](0023-a-cleanup-has-a-deadline.md)

## Context

A closed run kept its identities for the footprint retention, 72 hours by default (ADR 0016). They are nearly all of what the store holds: a run of 60 million parcels takes 7.2 GB with them, and a few megabytes without. An environment that runs its load test every day therefore needed room for three of them, and on a pod's own disk ([0029](0029-runs-outlive-the-orchestrators-storage.md)) there may be room for one.

Nothing read them. No dispatcher, pack or UI reads a closed run's footprint. When everything was cleaned up, they name records that are gone. They matter when something was left behind, and there the orchestrator did not use them either: a run closed without its unreachable instances, and when one of them came back, nobody told it. What it had claimed stayed in its team's store.

## Decision

- **A run that left nothing behind drops its identities as it closes.** Reading them answers `410 Gone` from that moment, and they are deleted right after, 2,000 reports to a transaction. A `clean-by` promise is an answer: what expires by itself is not left behind.
- **A run that left something keeps them for the footprint retention, or until it is cleaned up**, whichever comes first. It left something if it closed with an unreachable instance, with claims and no dispatcher to answer for them, at the cleanup deadline, or with identities lost with the storage.
- **An instance that comes back cleans up after the runs that closed without it.** Within the footprint retention, the run's cleanup opens again: the run goes from `closed` back to `cleanup`, and its dispatchers get `run.cleanup-ready`, as they always have. It holds no group, so nothing waits for it. When every instance has completed, it closes again, clean, and drops its identities. An instance whose declarations were lost with the storage declares them again first (ADR 0029).
- **An instance is back when it registers after its lease had lapsed, or as a new process** (a process makes its own secret). One that never went away has nothing new to offer, so its runs stay closed: a dispatcher that no notification reaches would otherwise open them again for as long as they are kept.
- **An instance back while its run is still cleaning up is waited for again**, for the same reason.
- **A run is kept from when it first closed.** `closedAt` does not move when its cleanup opens again, so an instance that comes and goes does not keep a run any longer.
- **The run, its journal and its claims counted by place stay for the retention**, 14 days, as before.
- **Freed pages are room.** They count toward what the store may still take, as the next run writes them before the file grows. They go back to the volume every hour, a few at a time.
- **A record key without a store limit is warned about at the start.** A pod's own disk looks as large as its node's.

## Consequences

- **The store is sized for the runs open at once**, not for three days of them. The guide gives a minimum.
- **A clean run's identities cannot be read after it.** Its journal counts them by place, and its streams generate them again.
- **`closed` is no longer always the end.** A suite is not affected: it judged the run as it closed, and failed it for what was left.
- **An upgrade drops what the store holds for runs that left nothing.** The schema has no way back, as with every upgrade.
- **A dispatcher with a fixed secret that restarts within its lease** is not seen to come back. The next time it is away for longer than its lease, it is.

## Alternatives

**A maximum size, clearing the oldest runs as it fills.** It clears a run that left something as readily as one that did not. With clean runs dropped at once there is little else to clear, and the reserve still refuses new runs before the disk is full.

**A shorter footprint retention.** It takes the time to clean up from the runs that need it, to make room from those that do not.

**Keep the run open for an unreachable instance.** A replica that scaled away never comes back, and every run it was on would stay open until the cleanup deadline.
