# QuakeShift — results

These numbers come from replays at 1× speed on one laptop on 29 November 2026. They are saved in [`replay_results.json`](results_api/replay_results.json) and shown on the console's Results page and at `/report/carbon`. [How to repeat them](README.md#compare-processing-modes)

## Non-functional requirements

| ID | Target | Measured | Result |
| --- | --- | --- | --- |
| N1 Latency | Saved within 60 s of the first P wave | p95 of 7.4–8.8 s in all six earthquake runs | Met |
| N2 Throughput | Kafka lag does not grow over 10 min with 10 stations | Not measured separately | Open |
| N3 Detection quality | Recall ≥ 90 % (performance, balanced), ≥ 80 % (eco) | 100 % in every run. Balanced was not part of the comparison. | Met for the two test earthquakes |
| N4 Energy efficiency | Eco uses ≥ 50 % less picker energy per station-hour than performance | 69 % less on Umbertide, 78 % less on Tyrol | Met |
| N5 Fault tolerance | No window lost after a picker crash | CI deletes a picker during the Umbertide replay and checks all 78 windows, a replacement pod and recall 1 | Met |
| N6 Scalability | More stations need only more partitions and pods | Not tested with 5 and 20 stations | Open |
| N7 Reproducibility | Same replay gives the same earthquakes | CI replays Umbertide on every push to `main` | Met |
| N8 Observability | Every service exposes `/metrics`, key signals in Grafana | Three Grafana dashboards with profile, lag, latency, energy and carbon | Met |

Precision on Umbertide was 50 % in carbon-aware and always-performance. Both found one extra 4-station event 28 s before the catalogue earthquake. Eco did not.

## Carbon per station-hour (SCI)

We use the Software Carbon Intensity, SCI = (E · I + M) per R:

- **R** is one station-hour of monitored waveforms. It grows with stations and time, so runs of different length stay comparable.
- **E** is the estimated picker and backfill energy: CodeCarbon host energy multiplied by the pickers' share of busy CPU time.
- **I** is the simulated location-based grid intensity for Austria, applied to each interval.
- **M**, the embodied carbon of the laptop, is not included. We have no reliable figure for its manufacture or its share of our use.

We do not subtract the idle baseline. Idle power is shared out by busy CPU time, so the picker figures are an upper estimate. Every mode uses the same method, so the comparison between modes holds.

### Normal monitoring

Quiet Tyrol recording, 10 minutes, 9 stations (1.5 station-hours), two runs of each mode:

| Mode | Picker energy (mWh / station-h) | SCI (gCO₂e / station-h) |
| --- | --- | --- |
| Always-performance | 37.0 | 0.0105 |
| Carbon-aware | 18.0 | 0.0029 |

Carbon-aware emits 73 % less, and 86 % less while the grid is dirty. Part of the work moves to clean hours as backfill, so it emits slightly more while the grid is clean.

**Carbon target.** We track picker gCO₂e per station-hour next to latency in Grafana, with a target of at most 0.005 g during normal monitoring. Carbon-aware meets it and always-performance does not. After an earthquake the controller switches to performance, so the value goes above the target for a while.

### During earthquakes

| Recording | Always-eco | Always-performance | Carbon-aware |
| --- | --- | --- | --- |
| Umbertide | 5.1 | 16.5 | 38.4 |
| Tyrol | 3.9 | 17.1 | 28.0 |

*Picker energy in mWh per station-hour.*

On these short recordings carbon-aware uses the most energy. The aftershock boost keeps performance running for 10 minutes, and backfill rechecks the eco windows (48 on Umbertide, 72 on Tyrol). Latency and recall stay the same. Earthquakes are rare, so normal monitoring makes up most of the running time.

We compare picker figures, not laptop totals. The laptop total includes Docker, the browser and other work. In the quiet runs it differed by 0.13 g between modes, while the pickers differed by 0.011 g.

## Limitations

- Two earthquakes and one quiet recording. Earthquake runs were done once per mode.
- Picker energy is estimated from CPU share, not measured per container.
- Grid intensity is simulated.
- Embodied carbon is left out and the idle baseline is not subtracted.
- One laptop, so no high availability, and scalability (N6) is untested.
