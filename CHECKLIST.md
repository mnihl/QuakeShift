# QuakeShift project checklist

**Presentation deadline · 5 December 2026**

**Shared reference · [Interface contracts](CONTRACTS.md)**

Use this as one shared list. Either teammate can pick up any unchecked item. Discuss shared decisions together and review each other's pull requests.

## 1. Agree on the basics

- [x] Verify that GitHub links the published commits to the expected accounts. Use feature branches and pull requests, with a teammate review before merging to `main`.
- [x] Choose 5–10 nearby European stations and 1–2 recorded earthquakes of magnitude 3 or higher. Commit the GEOFON replay download script and the matching EMSC reference CSV. Check that the three-station rule can trigger on the chosen data.
  - **Replay 1 · Umbertide.** Run `python scripts/download_replay.py` for the magnitude 4.6 event on 9 March 2023. The three-minute clip has three channels at 100 Hz from six INGV stations. Reviewed P arrivals for the eco stations `IV.ATVO`, `IV.ATMI`, and `IV.ATFO` span 1.16 seconds (INGV event `34297011`).
  - **Replay 2 · Tyrol.** Run `python scripts/download_replay.py tyrol` for the magnitude 3.6 event near Gschnitz on 31 October 2024. The three-minute clip has three channels at 100 Hz from nine Austrian stations. EMSC P arrivals for the eco stations `OE.SQTA`, `OE.MOTA`, `OE.WATA`, and `OE.FETA` span 4.99 seconds.
  - Use the EMSC row whose origin time falls inside the clip being evaluated. [Download script](scripts/download_replay.py) · [EMSC reference CSV](data/replay/emsc_reference.csv)
- [x] Benchmark PhaseNet and EQTransformer on the laptop CPU. Use 60-second windows published every 10 seconds.
  - Both models found enough matching P waves in each replay. PhaseNet took 0.12–0.15 s per three-minute clip and peaked at 421 MiB of RAM. EQTransformer took 0.30–0.42 s and peaked at 431 MiB. [Benchmark details](docs/adr/003-three-processing-profiles.md#cpu-benchmark)
- [x] Review the [interface contracts](CONTRACTS.md) with the confirmed window size.
  - [x] **Latency.** Use first P arrival to first live database commit. Record the 60-second target and how to report timing.
  - [x] **Duplicate messages and events.** Merge overlapping event ranges within one regional replay. Record how to handle repeated windows, picks, and back-fill updates.

## 2. Get one earthquake through the system

### Set up the shared cluster

- [x] Add the local [kind config](kind-config.yaml) and the [quakeshift namespace](k8s/base/namespace.yaml).
- [x] Set up Kafka under `k8s/kafka/` with a single-broker KRaft StatefulSet, a topic-init Job, and a lag exporter for Prometheus. Use six partitions for `waveforms`, three for `picks`, and seven days of retention for both.
- [x] Set up PostgreSQL under `k8s/postgres/` with a StatefulSet, persistent volume claim, Service, and initial SQL for `events`, `profile_changes`, and `backfill_periods`.

### Connect replay, detection, and results

- [x] Build the `ingestor`. Replay overlapping GEOFON windows, send them to `waveforms` with an idempotent Kafka producer, and include the `t_ingested` timing header. Add `/health`, `/ready`, and `/metrics`.
  - [x] Read the recordings and build 60-second windows every 10 seconds. Verified 78 windows for Umbertide and 117 for Tyrol. [Replay reader](ingestor/replay.py)
  - [x] Send the windows to Kafka at the original speed. A consumer received all 78 Umbertide windows with their waveform samples and timing headers intact. [Replay sender](ingestor/send.py)
  - [x] Add `/health`, `/ready`, `/metrics` (`quakeshift_windows_ingested_total`), structured JSON logs, Deployment serve mode, and [ingestor/Dockerfile](ingestor/Dockerfile) with pre-downloaded replays. Verified live in-cluster streaming to `kafka.quakeshift.svc:9092`.
- [x] Build one Python package for the pickers and the backfill job. Support `eco` (STA/LTA and PhaseNet on core stations), `balanced` (PhaseNet), and `performance` (EQTransformer), using the `live-pickers` consumer group. Backfill uses its own group, seeks to the recorded time, writes to `picks`, and commits offsets after a successful write. Add `/health`, `/ready`, and `/metrics`.
  - [x] Support `eco` (STA/LTA + PhaseNet on core stations), `balanced` (PhaseNet), and `performance` (EQTransformer) using INSTANCE v2 weights in the `picks` format. Verified all three profiles on Umbertide (3–6 stations in 1.10–3.36 s) and Tyrol (4–6 stations in 5.01–6.84 s). [Profiles](pickers/profiles.py)
  - [x] Add the Kafka `live-pickers` worker, `backfill` seek job (`BACKFILL_START`/`BACKFILL_END`), manual offset commits after write, structured JSON logs, and `/health`, `/ready`, and `/metrics` endpoints with unit tests. [Worker](pickers/worker.py)
  - [x] Run a live smoke test of the picker and backfill worker against local Kafka on `kind`. Live `balanced` worker processed and committed all 78 Umbertide windows in 5.1 s (90 picks, 6-station P cluster) with `/health`, `/ready`, `/metrics`, and Kafka headers verified; `backfill` job (`performance` / EQTransformer) sought `19:08:00Z–19:08:30Z`, filtered arrivals to the requested period (`67` in-period picks across 6 stations, `0` outside), committed 78/78 offsets in the `backfill` group, and exited cleanly.
- [x] Add `k8s/pickers/` manifests for the ingestor, `picker-eco`, `picker-balanced`, `picker-performance`, and the backfill Job template. Include readiness probes, CPU and memory limits, and the `CORE_STATIONS` ConfigMap.
  - [x] Added [pickers/Dockerfile](pickers/Dockerfile) (CPU-only PyTorch + pre-cached INSTANCE v2 weights) and manifests in `k8s/pickers/` ([ConfigMap](k8s/pickers/configmap.yaml) · [Ingestor](k8s/pickers/ingestor.yaml) · [Pickers](k8s/pickers/pickers.yaml) · [Backfill template](k8s/pickers/templates/backfill-job.yaml)). Verified all three picker Deployments scale to `1/1 Ready`, live `ingestor → Kafka → picker-balanced` streaming with `/metrics`, and `backfill-job.yaml` completing cleanly on `kind`.
- [x] Build and deploy the `associator`. Read `picks` with the `associator` group, merge repeated picks within ±0.5 seconds, and apply the three-station rule. Use the agreed PostgreSQL rule to insert or update an event and only commit the Kafka offset after the database write. Add `/health`, `/ready`, and `/metrics`.
- [x] Add a small synthetic `picks` producer so the associator can be tested before the real picker is ready.
  - Three sample picks produced one event. Pending picks survived an associator restart, saved events survived a database restart, and backfill preserved the original live timing. [Local check](README.md#test-the-associator-locally)
- [x] Build and deploy `results-api` with `GET /events`, `GET /events/{id}`, and `GET /history/profiles`. Verified filters, pick details, and profile history with sample PostgreSQL rows. [Local setup](README.md#read-results-locally)
- [x] Run one known earthquake through the real pipeline on `kind`. Check that the expected event appears in `GET /events`.
  - Fresh Umbertide replay in `balanced` mode streamed all 78 windows (`ingestor → Kafka → picker-balanced → Kafka → associator → PostgreSQL → results-api`). `GET /events` returned the M4.6 mainshock (`2023-03-09T19:08:08.710Z`, all 6 stations, 11 merged P/S picks) saved with **7.41 s** live pipeline latency (`after_third_station_s`: 6.29 s, well under the 60 s target), plus an unconfirmed 4-station detection 28 s earlier (`19:07:38.040Z`, 7 picks, 28.12 s latency).

## 3. Show the carbon-aware behavior

### Switch modes and run backfill

- [x] Build and deploy `carbon-signal`. Support a repeatable JSON scenario and a free European grid feed such as SMARD or Energy-Charts. Serve `GET /intensity`, `GET /forecast`, and `/metrics`.
  - Added [carbon_signal](carbon_signal/__main__.py) ([default scenario](carbon_signal/scenarios/default.json), [Dockerfile](carbon_signal/Dockerfile), [k8s/carbon-signal/deployment.yaml](k8s/carbon-signal/deployment.yaml)) supporting cyclic scenario replay and the live Fraunhofer Energy-Charts feed (`AT` / EU zones) with automatic fallback, Prometheus `quakeshift_carbon_intensity_gco2_kwh`, unit tests, and CI deployment to `kind`.
- [x] Build and deploy `carbon-controller` with Kubernetes permissions for scaling `picker-*` Deployments and managing `backfill-*` Jobs. Use a small mock picker Deployment to test the controller before the real images are ready.
  - [x] Switch modes for all three grid levels. Add cooldown and hysteresis, wait for the new picker to be ready before stopping the old one, and roll back if the switch fails.
  - [x] Use Kafka lag from Prometheus to scale the active mode from 1 to N replicas. Step down to a lighter mode only if scaling is insufficient, and update the older controller decision to match.
  - [x] Boost to `performance` for 10 minutes after a live event is recorded in PostgreSQL.
  - [x] Schedule `backfill-<id>` Jobs in the cleanest forecast window before Kafka's seven-day retention expires. Track progress in `backfill_periods`.
  - [x] Add `GET /status`, `POST /override`, `DELETE /override`, and `PUT /thresholds`.
  - Added [carbon_controller](carbon_controller/__main__.py) ([policy](carbon_controller/policy.py), [K8s client](carbon_controller/k8s.py), [Dockerfile](carbon_controller/Dockerfile)), least-privilege RBAC & Deployment in `k8s/carbon-controller/` (plus [mock pickers](k8s/carbon-controller/templates/mock-pickers.yaml)), updated [ADR-005](docs/adr/005-carbon-controller.md), unit tests in [tests/test_carbon_controller.py](tests/test_carbon_controller.py), and CI rollout verification on `kind`.
- [x] Add the minimal HTML/JS operator page. Connect the mode and threshold controls to the controller and test them against a stub controller URL. Add `GET /report/carbon` to compare emissions, recall, and estimated cloud compute cost with always-performance and always-eco.
  - Added [results_api/static/index.html](results_api/static/index.html) (`GET /`), controller proxy routes (`/controller/*`), and counterfactual [results_api/report.py](results_api/report.py) (`GET /report/carbon`) in [results_api/__main__.py](results_api/__main__.py), verified against a stub HTTP controller in [tests/test_results_api.py](tests/test_results_api.py).

### Measure and display results

- [x] Deploy Prometheus with pod discovery, cAdvisor, and the host CodeCarbon target. Verified all three scrape jobs on `kind`.
- [x] Deploy Grafana with its Prometheus datasource and the [QuakeShift dashboard](k8s/monitoring/grafana/dashboards/quakeshift.json).
- [x] Run CodeCarbon on the host and export `quakeshift_host_energy_kwh_total`. Use cAdvisor CPU time to estimate the cluster pod and picker shares. [Measurement guide](README.md#monitor-quakeshift)
- [x] Build the evaluator Job. Score catalogue matches, precision, detection delay, and backfill recovery. Publish the saved scores to Prometheus through `results-api`.
- [ ] Add `ai-pipeline.json` with pick rate by phase and mode, confidence distribution, inference and stage latency, Kafka throughput and lag, recall and precision, and backfill recovery.
- [ ] Add `system-energy.json` with cluster and picker kWh and gCO₂e, pipeline p95 against the 60-second target, active mode and switches, Kafka lag and replica counts. Add alerts for growing lag, stale stations, and failed switches.

## 4. Test, finish the diagrams, and prepare the presentation

### Tests and integration

- [ ] Add Dockerfiles and `pytest` unit tests for the ingestor, pickers, associator, results API, evaluator, carbon signal, and carbon controller. Expose `/metrics` on the long-running services as defined in the contracts.
- [ ] Send structured JSON logs to stdout. Include `timestamp`, `service`, and `profile`. Keep `window_id` or `event_id` in the seismic and results logs, and `reason` in the associator, carbon signal, and controller logs.
- [x] Add [GitHub Actions](.github/workflows/ci.yml) for lint and `pytest` on pull requests and `main`. On `main`, build and deploy the images to `kind`, stop the picker during Umbertide, and check that the expected event appears once.
- [x] Confirm the first run on GitHub passes and publishes the tested images to the container registry.
- [ ] Run the integrated system on `kind` with the real images. Check full replay, mode switches, backfill, and both dashboards. Keep the synthetic producer and mock picker for isolated tests.

### Assignment 1 feedback and architecture

- [ ] Fix [use-cases.puml](docs/architecture/use-cases.puml). Remove `<<include>>` from UC3 to UC1, show the Grid Carbon Source outside the system, and add an Operator actor. Keep UC1 at overview level.
- [ ] Fix [components.puml](docs/architecture/components.puml). Use UML provided and required interfaces and `<<use>>` dependencies. Keep actors, queues, database icons, and runtime data-flow arrows in the overview or sequence diagrams as appropriate.
- [ ] Fix [class.puml](docs/architecture/class.puml). Add types, visibility, and missing domain classes. Remove the runtime `CarbonController ..> Picker` link and rename `origin_time` to `first_pick_time`.
- [ ] Create `deployment.puml` and its SVG. Show the host, `kind` cluster, `quakeshift` namespace, Deployments, StatefulSets, backfill Job, and container artifacts.
- [ ] Fix [seq-mode-switch.puml](docs/architecture/seq-mode-switch.puml). Show low (performance), medium (balanced), and high (eco) in an `alt` block, with lag checks, cooldown, hysteresis, readiness, and rollback.
- [ ] Fix [seq-backfill.puml](docs/architecture/seq-backfill.puml). Show forecast scheduling, Kafka polling, and updates to `backfill_periods`.
- [ ] Draw the crash and deduplication sequence. Show Kafka polling, a picker crashing mid-window, redelivery, and a database update that avoids creating a duplicate.
- [ ] Render the UML diagrams in monochrome and re-export the SVGs.
- [x] Record the timing and duplicate rules in [ADR-010](docs/adr/010-latency-and-deduplication.md). Align [ADR-002](docs/adr/002-postgresql-results-store.md) with the agreed database schema and event matching rule.
- [ ] Update [ADR-004](docs/adr/004-profile-switch-by-scaling.md) through [ADR-009](docs/adr/009-ci-cd.md) for mode switching and scaling, the aftershock boost, forecast and retention deadlines, containers versus serverless and region versus grid intensity, host energy accounting, and the picker crash test.
- [ ] Update [ARCHITECTURE.md](ARCHITECTURE.md) and the [overview diagram](docs/architecture/overview.svg) to match the system that runs. Give the overview a clear color key.

### Experiments and presentation

- [x] Compare always-performance, always-eco, and carbon-aware with backfill on Umbertide and Tyrol. All six runs found their catalogue earthquake in 7.4–8.8 s. [Replay results](results_api/replay_results.json) include host energy, estimated cluster pod and picker energy, simulated emissions, and estimated compute cost.
  - In two quiet Tyrol comparisons, carbon-aware cut estimated picker and backfill emissions by 71–74% versus always-performance under the simulated grid. Both backfill jobs finished, and no aftershock boost fired.
- [ ] Write the final report covering the architecture, decisions, UML, trade-offs, energy accounting boundary, and experiment results.
- [ ] Rehearse the 15-minute presentation and Q&A together so either teammate can explain the system and its results.
