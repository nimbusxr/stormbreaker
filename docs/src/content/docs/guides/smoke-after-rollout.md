---
title: Smoke after a rollout
description: Check that a deployed service is alive and wired after every rollout, with a plain axx scenario and no run at all.
---

A smoke test asks one thing: is the service, as deployed, alive and wired? It is a small acceptance scenario, run against the environment after each rollout. It needs nothing of stormbreaker's coordination when it creates nothing:

```gherkin title="features/smoke/parcels-answers.feature"
Feature: The parcels service answers

  Scenario: The parcels service is up
    Given the parcels service with the following properties:
      | url | ${env:PARCELS_URL} |
    And a GET request to /ping
    When the request is executed
    Then the response status code is 200
```

Without stormbreaker's tags it opens no run: it runs in a bubble, and nobody can tell it ran.

## When a smoke writes

A smoke test that writes (it registers a parcel, say) creates data in a shared environment. List stormbreaker-core in the suite's packs ([install it](/guides/install/#the-packs)), tag the scenario so that it opens a run, and say what it creates. The team's dispatcher then cleans that up, like any run's.

axx's own steps send the request, and stormbreaker does not guess which value in it is an identity. The scenario says so, in one of three ways.

**The request holds it.** Say where, before the request is executed. Every request staged by hand is then read before it is sent:

```gherkin
@stormbreaker-group/delivery
Scenario: A parcel is registered
  Given the parcels service with the following properties:
    | url | ${env:PARCELS_URL} |
  And the requests are identified by $.reference
  And a POST request to /parcels
  And a request payload using an application/json empty content template
  And the request payload property reference is "PCL-70031518"
  When the request is executed
  Then the response status code is 202
```

Kafka events have the same: `the depot-scans kafka events are identified by the payload $.scanId`, or `by the header trace-id`.

**The scenario knows it, and no step can read it.** It is in the URL, or a step of another axx pack sends it (gRPC, GraphQL, a queue). Name it:

```gherkin
Given the run creates "CLM-20418" in claims at /claims
```

**The service makes it up.** Keep the value where the scenario checks the answer, then name it:

```gherkin
Then the response payload properties are:
  | id | $>claim |
And the run creates "${var:claim}" in claims at /claims
```

An identity named after its record exists is still cleaned up. The dispatcher's `Prepare` runs for it too, though, so it finds the record already there: it must not fail on it, or write over it.

`in` is the store the dispatcher looks in, and `at` is the place in it. For a request, these are the service's name and the request's path.

A scenario that sends a `POST`, `PUT` or `PATCH`, or publishes an event, and ends without declaring an identity by hand gets a warning in its log: nobody cleans up what it created.

## Practice

- **The verdict names what it judged.** Say the environment, the region and the version in the report: tag scenarios, or pass them as properties.
- **Block or warn: the team decides.** Whether a red smoke stops a rollout is the team's call, in its pipeline.
- **Run it on a schedule too.** The same scenario, run every few minutes, is a continuous probe.
- **Keep it small.** A smoke checks that the service is alive and wired, not every behavior: functional acceptance belongs where feedback is fastest, before deployment.
