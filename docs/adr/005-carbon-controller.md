# ADR-005: Own carbon controller with scenario and live grid signals

**Status:** Accepted · **Use cases:** UC2, UC3

## Context

Something must decide which profile runs, how many picker replicas are needed, and when back-fill may start. The decision depends on the carbon intensity of the grid, recent earthquake activity, and our latency/backlog SLOs. For the demo and repeatable tests, the carbon signal must be controllable while still supporting real European grid data.

## Decision

Write a small **carbon controller** service (`carbon_controller/`). Every 30 seconds it:

1. reads the carbon intensity and 24-hour forecast from **carbon-signal** (`GET /intensity`, `GET /forecast`), which replays a repeatable **JSON scenario** or fetches a live European feed (Energy-Charts),
2. reads the Kafka lag of the `live-pickers` consumer group from Prometheus and checks PostgreSQL for live earthquakes recorded in the last 10 minutes,
3. evaluates priority rules:
   - **Manual override** (`POST /override`) takes precedence until expiry or `DELETE /override`,
   - **Aftershock boost** forces `performance` for 10 minutes after a live earthquake is saved in PostgreSQL,
   - **SLO lag guard** scales the active picker Deployment horizontally from `1` to `N` replicas when Kafka lag grows; only if lag stays high at `max_replicas` does it **step down** to a lighter, faster profile (`performance → balanced → eco`) to protect the 60-second latency target,
   - **Carbon bands with hysteresis and cooldown** choose `performance` for low, `balanced` for medium, and `eco` for high. The default band boundaries are 150 and 300 gCO₂/kWh. A 15 gCO₂/kWh margin around each boundary depends on the active profile. A 180 s cooldown (25 s on the local demo cluster) limits grid-driven switches,
4. performs safe profile switches (ADR-004): scales the new `picker-*` Deployment up, waits for readiness, scales the old one to `0`, logs the switch to `profile_changes`, and rolls back if the new pods fail to become ready,
5. schedules `backfill-<id>` Jobs in the cleanest forecast window before Kafka's 7-day retention expires and tracks status in `backfill_periods` (ADR-006).

## Alternatives

| Option | Why not |
| --- | --- |
| KEDA or HPA only | They scale replicas based on load, but cannot choose a model, boost for aftershocks, or schedule green back-fill. |
| Step *up* to a heavier model under lag (original draft) | Heavier models are slower per window and worsen lag; scaling replicas first and stepping *down* under sustained saturation protects latency. |
| Real grid data only | Not repeatable during a 15-minute demo; supporting both a deterministic JSON scenario and Energy-Charts covers demos and real-world runs. |
| Switch profiles by hand | Not carbon-aware (kept only as an explicit operator override). |

## Consequences

- ✅ Simple, pure policy rules that are fully unit-testable without a cluster.
- ✅ Same scenario gives repeatable mode switches and back-fill timing for experiments.
- ✅ Least-privilege Kubernetes RBAC: scoped only to `picker-*` Deployments and `backfill-*` Jobs in `quakeshift`.
- ❌ Custom controller code must handle rollback and retention deadlines carefully.
- ❌ Simulated scenario emissions are labelled separately from live Energy-Charts data.

## Sustainability

This is where carbon awareness happens: heavy models and back-fill shift into clean grid windows, horizontal scaling handles bursts before degrading model quality, and aftershock boost preserves recall right when earthquakes cluster.
