# ADR-008: CodeCarbon with Prometheus and Grafana

**Status:** Accepted · **Use cases:** UC2, UC4, UC5

## Context

We must report carbon metrics and show dashboards for system health and model behaviour. The carbon controller also needs live numbers (Kafka lag) to decide.

## Decision

- **CodeCarbon** runs on the host in machine mode, outside Docker and Kubernetes. It estimates CPU, GPU and RAM energy across the machine. The estimate excludes peripherals and wall-power losses.
- **Prometheus** collects service and host metrics. The replay comparison allocates host energy by each group's share of busy CPU time, using cAdvisor for pod CPU time. Picker figures include backfill and are estimates.
- **Grafana** displays metrics. Replay emissions use the simulated grid intensity for each part of the run, including the cleaner period used for backfill.
- The replay report shows energy and gCO₂e totals per run. Compare matched replays over the same station set and duration.

## Alternatives

| Option | Why not |
| --- | --- |
| Kepler (Kubernetes energy exporter) | Needs hardware counters that are often missing inside VMs and kind; more setup. Possible later. |
| External power meter | Most accurate, but we do not have one. |
| Cloud Carbon Footprint | Built for cloud bills; we run locally. |
| ELK stack | Focused on logs; our main data are numbers over time. |

## Consequences

- ✅ Standard tools that are well documented and easy to demo.
- ✅ The same metrics serve the dashboards and the controller.
- Host energy includes other activity on the machine. The CPU share approximates energy attribution and includes the backfill job.
- ❌ Prometheus and Grafana use some CPU and memory themselves.

## Sustainability

Compare the same recordings and grid scenario across profiles. Report host energy and estimated picker energy separately, since background activity can change the host total.
