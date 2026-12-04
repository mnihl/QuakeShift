# ADR-006: Green back-fill by re-reading Kafka

**Status:** Accepted · **Use cases:** UC3

## Context

Eco checks fewer stations and skips quiet windows, so it can miss smaller earthquakes. Backfill checks those recordings again and tries to run when electricity is cleaner.

## Decision

The controller records completed eco periods in PostgreSQL. It uses the grid forecast to choose a cleaner slot before the oldest recording expires. A due slot or a clean grid can start a job when live lag is low. Within 12 hours of expiry, it schedules the period immediately, still subject to the lag check.

The Job seeks the `waveforms` topic with its own `backfill` group, runs EQTransformer on all stations, and publishes only picks inside the period. The controller records whether the Job finished, failed after its Kubernetes retries, needs a retry because it disappeared, or expired.

The associator adds missed earthquakes or merges extra picks into overlapping events. It keeps the original timing and profile of live detections. [Event matching](010-latency-and-deduplication.md)

## Alternatives

| Option | Why not |
| --- | --- |
| No back-fill | Eco would permanently lose small earthquakes. |
| Separate waveform archive (files or object storage) | Stores the data twice and needs its own retention handling. |
| Download the data again from GEOFON | Extra network traffic and depends on the external service. |

## Consequences

- ✅ Eco loses less in the long run, which makes it easier to accept.
- ✅ Uses the same picker code and the same associator path as live detection.
- ❌ Back-fill must happen within the 7-day retention, otherwise the data is gone.
- ❌ Earthquakes found by back-fill arrive late, so they do not count towards the 60 s latency target.

## Sustainability

Running EQTransformer at lower carbon intensity reduces emissions for the same work. The replay comparisons also count the energy added by running backfill.
