# ADR-010: Live timing and duplicate handling

**Status:** Accepted · **Use cases:** UC1, UC3

## Context

N1 needs a clear start and end point for the 60-second target. Kafka delivers at least once, and live pickers and backfill can report the same earthquake, so the pipeline must not save it twice.

## Decision

Measure latency from the first P arrival in the station set to the first live database commit. Keep the 60-second target from Assignment 1. Use a reviewed arrival shifted onto the 1× replay clock for an independent check. The live metric uses the earliest P pick available at commit. Time from the third station is a diagnostic. Backfill-only events have no live latency.

Kafka can deliver a message again, so consumers confirm it after saving their output. The pipeline identifies waveform windows by ID, merges nearby picks from the same station and phase, and saves one event for overlapping time ranges in each regional run. Back-fill adds evidence to the same event and keeps its original live timing. [Timing and delivery rules](../../CONTRACTS.md#1-timing-and-delivery)

## Alternatives

| Option | Why not |
| --- | --- |
| Start the timer at the third station or at ingestion | Tells us less about the full delay seen by an operator. |
| Match events by shared stations | Can split one quake into two results when eco and back-fill use different stations. |
| Match events by rounded time buckets | Can split a detection at a bucket boundary. Adding a region to the match makes sense if we later run several regions together. |

## Consequences

- ✅ One event per earthquake, even after redelivery or backfill.
- ✅ The live timer matches the delay an operator sees.
- ❌ The live timer includes the wait for waves to reach more stations.
- ❌ The time-only rule can join separate quakes if their padded ranges overlap. We use one regional replay per result set and test redelivery and back-fill against both clips.

## Sustainability

Recording live and back-fill timing separately lets us compare energy use with how long each mode takes to report an earthquake.
