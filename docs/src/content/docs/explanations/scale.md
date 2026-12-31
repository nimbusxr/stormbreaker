---
title: Scale
description: What one orchestrator and one runner handle, measured in a closed environment, and what to plan for in yours.
---

One orchestrator serves a whole environment, and a scenario's traffic comes from the CI runner that runs it.

## What it handles

| | Measured in a closed environment | Plan for in yours |
|---|---|---|
| Runs an hour, one orchestrator | 7,200 smoke runs and 180 integration runs at an hour's pace, every one clean, on 2 CPUs | 2,400 an hour on 2 vCPUs, with room to grow |
| Runs open at once | 262 | over 100 |
| Dispatcher instances | 6,900 | several thousand |
| Time stormbreaker adds to a run | 0.3 s for the gate to open, 0.5 s to close after cleanup | about a second, plus your dispatchers' own work |
| Largest run | 1 billion identities | hundreds of millions |
| Traffic from one runner | 320,000 HTTP requests a second, or 1,430,000 Kafka events, on 8 cores ([by cores and size](#one-runners-traffic)) | about 20,000 HTTP requests a second, or 60,000 small Kafka events, for each vCPU |
| Orchestrator memory | under 900 MiB | 2 GiB |

The closed environment is one machine, an Apple M4 Max, with the orchestrator in a Linux container limited to 2 CPUs and 2 GiB. Thousands of dispatcher instances reach it over a container network, but they are stand-ins, not your services. In a real environment, cloud vCPUs are slower, network storage takes longer to commit a write, and your dispatchers' prepare and cleanup take as long as your systems do. The planning column leaves room for all three.

## What limits it

- **The orchestrator's one writer.** Every change is a transaction on one database connection. At 2,400 smoke runs an hour it was busy 15% of the time, and 28% at three times that. Watch `rate(stormbreaker_writer_busy_seconds_total[5m])`, and add CPU or faster storage as it nears 0.7. Past what one writer does, the store moves to Postgres ([roadmap](/explanations/roadmap/)).
- **A group takes one run at a time.** Runs never share a dispatcher, so a 2-minute smoke run holds its group for about 3 minutes: about 20 runs an hour. A service in every team's group would hold all of them up. Leave it out of the smoke groups, and mock it there ([mock partners](/guides/mock-partners/)).
- **Your brokers, for Kafka.** The events above went to one unreplicated broker. Replication, durability settings and larger events all lower what a cluster takes. A publish past that stops and says the target is not keeping up, rather than reporting a lower rate as if it were the one asked for. Plan by bytes, not events: a million events of 1 KB is a gigabyte a second.
- **A runner's CPU.** Past what one runner sends, a run needs several. Sharding a run across runners is on the [roadmap](/explanations/roadmap/).

## One runner's traffic

The highest rate held, by the runner's cores:

| Cores | HTTP, 140 B | HTTP, 1 KB | HTTPS, 140 B | Kafka, 140 B | Kafka, 1 KB |
|---|---|---|---|---|---|
| 1 | 59,000 | 56,000 | 51,000 | 261,000 | 196,000 |
| 2 | 99,000 | 89,000 | 74,000 | 413,000 | 319,000 |
| 4 | 187,000 | 174,000 | 151,000 | 882,000 | 596,000 |
| 8 | 320,000 | 298,000 | 285,000 | 1,432,000 | 1,047,000 |

Requests and events a second, as JSON. Held means that every one left on schedule and was answered: at least 98% of the rate asked for, and 99% of them within 20 ms of their due time for HTTP. For Kafka, every event was then counted in the topic. In Avro, 8 cores published 700,000 small events a second, the highest rate tried.

Held for a minute, 8 cores sent 270,000 HTTP requests a second, with a p99 latency of 14 ms, or 1,200,000 Kafka events.

The runner had its cores to itself, in a Linux container, and what it sent to had 8 others: a server that only answers, or one Kafka broker without replicas. So this is the most a runner of that size sends, not what a service takes. A real service's latency does not lower the rate, but it takes connections: `maxConnections` divided by the latency is the most requests a second ([connections](/guides/drive-rest-load/#connections)).

Past these rates, most of an HTTP load's CPU goes to Go's HTTP client and the network, and most of a Kafka load's to generating its records. A fixture with many fields and expressions costs more to generate than these, which have a handful. The larger events are padded with one repeated letter, which the producer's compression all but removes on its way to the broker.

## Sizing

- **The orchestrator:** 2 vCPUs, 2 GiB and an SSD volume serve the environment above. Size the volume for the runs open at once, about 40 bytes for each claim: a run of 60 million identities with one team deriving from them comes to about 7 GB ([size its volume](/guides/deploy-the-orchestrator/#size-its-volume)).
- **The readiness timeout:** your largest run's. Sixty million identities opened their gate in under 2.5 minutes on 2 CPUs; allow 5 to 10 minutes for each hundred million.
- **Runners:** one vCPU for each 20,000 HTTP requests a second, or each 60,000 small Kafka events. That is half of what a core did above, or less, as a cloud vCPU is often half a core, and a slower one.

## How it was measured

The enterprise test runs a large organization's busiest hour against an orchestrator in its own container. It has 2,000 services, each with a dispatcher in three regions, and a smoke run on every deploy, 40 a minute. Each smoke run has 1,000 identities and 2 minutes of traffic. It also has an integration run every minute, and a load run of 60 million identities in the middle. Run it yourself with Docker:

```sh
scripts/scale-enterprise.sh                                    # the peak hour
STORMBREAKER_SCALE_SMOKE_RATE=120 STORMBREAKER_SCALE_PEAK=10m scripts/scale-enterprise.sh   # three times it
```

Each part also has a scale test of its own, behind the `scale` build tag: `go test -tags scale -run <Test> -v ./internal/scale ./packs/...`. The tests are `DispatcherAtScale` (identities in one run), `OrganizationAtScale`, `RESTDriverCeiling`, `RESTSustained`, `PublishAtScale` (Kafka, against a broker of your own), `RESTScaling` and `KafkaScaling` (the table above), and `RESTLayers` and `KafkaLayers` (what generating, scheduling and sending each reach alone).
