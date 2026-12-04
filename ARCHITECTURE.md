# QuakeShift — architecture

QuakeShift replays recordings from European seismometer stations at their original speed and detects likely earthquakes as the data arrives. It adjusts the picker to the carbon intensity of the grid and can recheck recordings later. The services run on CPUs in a local Kubernetes cluster. The energy tracker runs on the host laptop.

![QuakeShift architecture overview](docs/architecture/overview.png)

**Contents:** [1. Specification](#1-project-specification) · [2. Use cases](#2-architecturally-significant-use-cases) · [3. Architecture](#3-architecture) · [4. Decisions](#4-architecture-decisions)

## 1. Project specification

### Background in one minute

- A **seismometer** records ground shaking, 100 values per second. **GEOFON** (GFZ Potsdam) streams data from about 300 open stations over the **SeedLink** protocol.
- An earthquake sends a fast **P wave** and a slower **S wave**. **Picking** means marking when each wave reaches a station. A *pick* is one such timestamp.
- **STA/LTA** is a classic, almost free trigger: it compares the signal level of the last second with the last 30 seconds.
- **PhaseNet** and **EQTransformer** are pretrained neural networks (SeisBench library) that pick much more accurately. EQTransformer is the larger, slower one.
- If **3 or more stations** report P-wave arrivals within 10 seconds, QuakeShift flags a likely earthquake. We check detections against the **EMSC** catalogue.

### Features

| ID | Feature |
| --- | --- |
| F1 | Download archived station data and replay it at the original speed. |
| F2 | Pick P and S arrivals with PhaseNet or EQTransformer. Eco uses STA/LTA to decide which windows to check. |
| F3 | Combine picks from several stations into earthquakes, store them and serve them through an HTTP API. |
| F4 | Switch between three processing profiles (eco, balanced, performance) based on the carbon intensity of the grid. |
| F5 | Back-fill: when the grid is clean, re-check eco periods with EQTransformer to find missed earthquakes. |
| F6 | Evaluate detections against the EMSC catalogue (recall, precision, delay). |
| F7 | Dashboards for system health, model behaviour, energy use and emissions. |
| F8 | Operator console for viewing detections, overriding the active profile, and changing carbon thresholds. |
| F9 | Replay comparison of always-eco, always-performance, and carbon-aware runs, including backfill recovery and estimated emissions. |

| Profile | When | What runs |
| --- | --- | --- |
| Performance | low carbon intensity | EQTransformer on all stations |
| Balanced | medium | PhaseNet on all stations |
| Eco | high carbon intensity | STA/LTA first; PhaseNet only on triggered windows of core stations |

### Non-functional requirements

Targets are a first draft; we check them on replayed data.

| ID | Quality | Target | How we check it |
| --- | --- | --- | --- |
| N1 | Latency | An earthquake of magnitude ≥ 3 is saved within **60 s** of the first P wave reaching a station, in every profile. | Compare the reviewed arrival with the first live database commit at 1× replay. See [timing and delivery](CONTRACTS.md#1-timing-and-delivery). |
| N2 | Throughput | With 10 stations, the Kafka lag of the live pickers does not grow over 10 minutes. | Kafka lag metric |
| N3 | Detection quality | Recall ≥ **90 %** for magnitude ≥ 3 in performance and balanced, ≥ **80 %** in eco. | Evaluator vs EMSC |
| N4 | Energy efficiency | Eco uses at least **50 % less** picker energy per station-hour than performance. | Compare estimated picker energy on the same station set and replay duration. |
| N5 | Fault tolerance | If a picker pod crashes, no waveform window is lost and processing restarts within 1 minute. | Kill a pod during replay |
| N6 | Scalability | More stations only need more Kafka partitions and picker pods, no code changes. | Replay with 5 and 20 stations |
| N7 | Reproducibility | The same replay, model versions and configuration give the same earthquakes. | CI replay test |
| N8 | Observability | Every service exposes `/metrics`; profile, lag, latency and energy are visible in Grafana. | Dashboard review |

**Constraints:** no model training or fine-tuning; CPU only (laptops with 16 GB RAM); local Kubernetes (kind or minikube); free and open data only.

## 2. Architecturally significant use cases

![QuakeShift use cases](docs/architecture/use-cases.png)

| Use case | What happens | Why it shapes the architecture |
| --- | --- | --- |
| **UC1 Detect earthquakes** | Save likely earthquakes from station recordings. | Live detection target (N1). |
| **UC2 Adjust the picker profile** | Low carbon favours performance, medium favours balanced, and high favours eco. Lag, aftershock boosts, and operator overrides can change the choice. | Needs a controller with Kubernetes access and safe handover between pickers. |
| **UC3 Recheck saved recordings** | Schedules a separate job to re-read eco periods with EQTransformer, preferably when the grid is cleaner. | Needs data to stay available after it is processed (Kafka retention) and duplicate-safe writes. |
| **UC4 Evaluate detections** | The evaluator compares our earthquakes with the EMSC catalogue. | Needs repeatable replays and quality metrics for each profile (N3, N7). |
| **UC5 View results and metrics** | The operator reads earthquake results and watches Grafana. | Needs a results store and monitoring. |

## 3. Architecture

### Components

![QuakeShift component diagram](docs/architecture/components.png)

A dashed «use» arrow points from a component to something it depends on. For example, the associator uses Kafka and PostgreSQL.

| Component | Responsibility |
| --- | --- |
| **Ingestor** | Reads recordings downloaded through EIDA and sends 60-second windows to Kafka every 10 seconds. |
| **Kafka** | Topic `waveforms` (kept 7 days) and topic `picks`. Buffers data between services and keeps it for back-fill. |
| **Live picker** | Reads waveform windows from Kafka and sends likely wave arrival times back as picks. The three profiles share one Kafka consumer group. |
| **Back-fill job** | Rechecks saved waveform windows from eco periods with EQTransformer and sends any extra picks to Kafka. |
| **Associator** | Groups P-wave picks from at least three stations within 10 seconds. Saves events in PostgreSQL and merges overlapping detections within one regional run. |
| **PostgreSQL** | Stores earthquakes and the history of profile changes. |
| **Results API** | Serves the console, events, and reports. Forwards operator controls to the controller. |
| **Carbon signal** | Provides current and forecast grid carbon intensity from a scenario or live feed. |
| **Carbon controller** | Uses grid carbon intensity and Kafka lag to manage pickers. Schedules backfill for cleaner periods and starts jobs through Kubernetes. |
| **Evaluator** | Compares results from the API with a saved EMSC reference file. |
| **Prometheus** | Collects metrics such as detection latency, Kafka lag, host energy, and CPU use. |
| **Grafana** | Reads metrics from Prometheus and displays them on dashboards. |
| **CodeCarbon host exporter** | Runs on the host laptop outside Kubernetes and exposes estimated host CPU, GPU, and RAM energy to Prometheus. |

### Behaviour

**Detect an earthquake (UC1)**

![Detect an earthquake](docs/architecture/seq-detect.svg)

**Carbon-aware profile switch (UC2)**

![Profile switch](docs/architecture/seq-mode-switch.svg)

**Schedule and run backfill (UC3)**

![Back-fill](docs/architecture/seq-backfill.svg)

**Recover after a picker restart**

![Kafka redelivery and duplicate handling](docs/architecture/seq-redelivery.svg)

### Data model and services

![QuakeShift class diagram](docs/architecture/class.svg)

### Deployment

![QuakeShift deployment on a laptop](docs/architecture/deployment.svg)

### Timing and duplicate handling

- **Latency.** The 60-second target starts at the first P-wave arrival in the station set and ends when PostgreSQL confirms the first live save. For a 1× replay, shift the reviewed arrival onto the replay clock. The live dashboard uses the earliest P arrival picked by the system. Report misses separately and keep backfill out of the live metric.
- **Duplicates.** Kafka consumers confirm a message after saving their output, so a crash can repeat a window. The associator uses the pick ID for exact repeats and keeps the higher-confidence pick for the same station and wave type within 0.5 seconds. Overlapping event ranges in the same regional run share one row. Backfill can add evidence to that row while preserving its original live timing. [Exact timing and delivery rules](CONTRACTS.md#1-timing-and-delivery)

### CI/CD and monitoring

- **Pull requests and `main`:** GitHub Actions runs lint and tests, including the Umbertide picker tests.
- **On `main`:** build the images, deploy them to a temporary kind cluster, and replay Umbertide with a picker restart. Publish the tested images to GitHub Container Registry with the commit hash.
- **Monitoring:** Prometheus collects latency, Kafka lag, active profile, CPU, memory, host energy and evaluation scores. Grafana displays metrics from Prometheus.

### Carbon metrics

CodeCarbon runs in machine mode on the laptop, outside Kubernetes. Its CPU, GPU and RAM estimate includes other activity on the host. We estimate the picker and backfill share using their CPU time from cAdvisor divided by the host's busy CPU time. The replay report multiplies each interval's energy by its simulated grid intensity and adds the results. Report host and estimated picker figures separately. [Energy accounting](docs/adr/008-measurement-and-monitoring.md) · [Measured results](RESULTS.md)

## 4. Architecture decisions

Each decision is a short record with context, alternatives, consequences and sustainability impact.

| ADR | Decision |
| --- | --- |
| [ADR-001](docs/adr/001-kafka-message-broker.md) | Kafka as the message broker |
| [ADR-002](docs/adr/002-postgresql-results-store.md) | PostgreSQL for results only |
| [ADR-003](docs/adr/003-three-processing-profiles.md) | Three processing profiles from pretrained models |
| [ADR-004](docs/adr/004-profile-switch-by-scaling.md) | Switch profiles by scaling Deployments |
| [ADR-005](docs/adr/005-carbon-controller.md) | Own carbon controller with a simulated signal |
| [ADR-006](docs/adr/006-green-backfill.md) | Green back-fill by re-reading Kafka |
| [ADR-007](docs/adr/007-local-kubernetes-cpu.md) | Containers on local Kubernetes, CPU only |
| [ADR-008](docs/adr/008-measurement-and-monitoring.md) | CodeCarbon with Prometheus and Grafana |
| [ADR-009](docs/adr/009-ci-cd.md) | GitHub Actions with a temporary kind cluster |
| [ADR-010](docs/adr/010-latency-and-deduplication.md) | Live timing and duplicate handling |

[How to edit the diagrams](docs/architecture/README.md) · [Local vs server deployment](DEPLOYMENT_COMPARISON.md) · [Project checklist](CHECKLIST.md)
