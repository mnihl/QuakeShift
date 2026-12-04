# QuakeShift

QuakeShift is a **carbon-aware earthquake detection system** for *AI Architecture & Cloud Computing*. It runs pretrained seismic models on open European seismometer data, adapts processing profiles and replica counts to the electricity grid's carbon intensity and latency SLOs, and time-shifts back-fill of eco periods into cleaner grid windows.

**Repository:** <https://github.com/mnihl/QuakeShift>

**Current status.** Recordings flow end-to-end through local Kubernetes (`ingestor → Kafka → picker → Kafka → associator → PostgreSQL → results-api`). [Project checklist](CHECKLIST.md)

The pipeline uses **CPU-only containers on local Kubernetes (`kind`)** and pretrained models.

`GEOFON replay → ingestor → Kafka → picker → Kafka → associator → PostgreSQL → results API`

Pickers mark P- and S-wave arrival times per station; the associator combines picks across stations into deduplicated earthquake events. A carbon controller switches picker profiles, scales replicas under lag, boosts sensitivity for aftershocks, and schedules green back-fill Jobs.

## Quick start

Install Docker Desktop, kind, kubectl and Python 3.11, then run this from the repo folder:

```powershell
.\quakeshift.ps1
```

The first run creates the kind cluster, builds and loads the images, deploys every service and installs the host energy exporter. This takes a while because it downloads the models and recordings. Later runs start Docker if needed, wait for the services, and open the console at `http://localhost:8000`, Grafana at `http://localhost:3000` and Prometheus at `http://localhost:9090`. Keep the window open while you use QuakeShift and press Ctrl+C to stop.

After changing code, run `.\quakeshift.ps1 -Rebuild` to rebuild the images and redeploy. The sections below show the individual steps.

## Run the Umbertide replay locally

Start Docker Desktop and run `kind create cluster --config kind-config.yaml` if the cluster is new. From the repo folder, deploy Kafka and leave the port-forward running.

```powershell
kubectl --context kind-quakeshift apply -f k8s/base/namespace.yaml
kubectl --context kind-quakeshift apply -f k8s/kafka/
kubectl --context kind-quakeshift -n quakeshift wait --for=condition=complete job/kafka-topics --timeout=300s
kubectl --context kind-quakeshift -n quakeshift port-forward svc/kafka 19092:19092
```

In another PowerShell window, use Python 3.11 and run the sender.

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r ingestor/requirements.txt
.\.venv\Scripts\python scripts/download_replay.py
$env:KAFKA_BOOTSTRAP = "localhost:19092"
.\.venv\Scripts\python -m ingestor.send
```

The first windows go out after 60 seconds. After three minutes, Kafka should acknowledge 78 windows across six stations. For Tyrol, add `tyrol` to the download and sender commands.

## Test the associator locally

With Kafka running in kind, set up PostgreSQL and load the associator image.

```powershell
kubectl --context kind-quakeshift apply -k k8s/postgres
kubectl --context kind-quakeshift -n quakeshift rollout status statefulset/postgres --timeout=300s
docker build -t quakeshift-associator:local associator
kind load docker-image quakeshift-associator:local --name quakeshift
kubectl --context kind-quakeshift apply -f k8s/associator/
kubectl --context kind-quakeshift -n quakeshift rollout status deployment/associator --timeout=120s
```

PostgreSQL loads the schema when it first creates its data directory. After rebuilding and loading the associator image, restart the deployment to use the new image.

Send three made-up P arrivals. After the associator logs an `inserted` event, check for one row with three stations. Start real replay comparisons with fresh results.

```powershell
kubectl --context kind-quakeshift -n quakeshift exec deployment/associator -- python -m associator.sample_picks
kubectl --context kind-quakeshift -n quakeshift exec postgres-0 -- psql -U quakeshift -d quakeshift -c "SELECT first_pick_time, station_count, source FROM events WHERE first_pick_time = '2000-01-01T00:00:00Z';"
```

## Deploy the ingestor, pickers, and backfill on kind

With Kafka running in kind, build and load the ingestor and picker images, then deploy `k8s/pickers/`. By default `picker-balanced` runs (`replicas: 1`) while `picker-eco` and `picker-performance` stay at `0`, and `ingestor` replays Umbertide once.

```powershell
docker build -t quakeshift-pickers:local pickers
docker build -f ingestor/Dockerfile -t quakeshift-ingestor:local .
kind load docker-image quakeshift-pickers:local quakeshift-ingestor:local --name quakeshift
kubectl --context kind-quakeshift apply -f k8s/pickers/
kubectl --context kind-quakeshift -n quakeshift rollout status deployment/picker-balanced --timeout=120s
kubectl --context kind-quakeshift -n quakeshift rollout status deployment/ingestor --timeout=120s
```

After loading a rebuilt image, restart the deployment that uses it.

To switch picker profiles manually, scale the target deployment up and the current one down (to replay Tyrol on start, set `REPLAY_CLIP` in [k8s/pickers/configmap.yaml](k8s/pickers/configmap.yaml)):

```powershell
kubectl --context kind-quakeshift -n quakeshift scale deployment/picker-eco --replicas=1
kubectl --context kind-quakeshift -n quakeshift rollout status deployment/picker-eco --timeout=120s
kubectl --context kind-quakeshift -n quakeshift scale deployment/picker-balanced --replicas=0
```

To run a backfill Job over a recorded UTC period using `EQTransformer`:

```powershell
(Get-Content k8s/pickers/templates/backfill-job.yaml -Raw).Replace('${PERIOD_ID}','demo').Replace('${BACKFILL_START}','2023-03-09T19:08:00Z').Replace('${BACKFILL_END}','2023-03-09T19:08:30Z') | kubectl --context kind-quakeshift apply -f -
kubectl --context kind-quakeshift -n quakeshift wait --for=condition=complete job/backfill-demo --timeout=180s
kubectl --context kind-quakeshift -n quakeshift logs job/backfill-demo
kubectl --context kind-quakeshift -n quakeshift delete job/backfill-demo
```

Restarting the ingestor (`kubectl --context kind-quakeshift -n quakeshift rollout restart deployment/ingestor`) replays the clip into the same cluster. Saved events keep their original latency.

For a fresh timing run, create a separate cluster with `kind create cluster --name quakeshift-replay --config kind-config.yaml`. Repeat the setup commands with `--name quakeshift-replay` for image loads and `--context kind-quakeshift-replay` for `kubectl`.

Run `python -m pytest` for the local tests.

## Read results locally

With PostgreSQL ready in kind, deploy the API and forward its port.

```powershell
docker build -t quakeshift-results-api:local results_api
kind load docker-image quakeshift-results-api:local --name quakeshift
kubectl --context kind-quakeshift apply -f k8s/results-api/
kubectl --context kind-quakeshift -n quakeshift rollout status deployment/results-api --timeout=120s
kubectl --context kind-quakeshift -n quakeshift port-forward svc/results-api 8000:8000
```

After rebuilding and loading the image, run `kubectl --context kind-quakeshift -n quakeshift rollout restart deployment/results-api` so the service picks up the new build.

Open `http://localhost:8000/` for the operator console, served by `results-api`. It refreshes every 4 seconds and has five pages:

- **Overview:** grid carbon intensity, active profile, detected earthquakes, the quiet-replay savings, the detection pipeline, the carbon timeline, and a demo panel to set the simulated grid or start a replay.
- **Earthquakes:** saved events with their time to save against the 60-second target. Select one to see its P and S picks per station and a station map.
- **Carbon & switching:** carbon intensity with band thresholds, the active profile and each switch with its reason, plus the green backfill queue.
- **Results:** the measured replay comparison of carbon-aware, always-performance and always-eco runs from `/report/carbon`.
- **Controls:** simulated grid signal, replays, profile override, and carbon thresholds and cooldown.

The sidebar shows whether every service is reachable and links to Grafana (`GRAFANA_PUBLIC_URL`).

For direct JSON endpoints, use `/events`, `/events/{id}`, `/backfills`, `/history/profiles`, `/system/status`, `/carbon/timeline`, `/geo`, or `/report/carbon`. To see a sample event without replaying waveforms, run the associator check above.

## Score a replay

After a fresh replay, run `python -m evaluator umbertide` (or `tyrol`) with the results API on port 8000. It scores events against EMSC using the closest first arrival within 10 seconds. Use `kubectl logs -n quakeshift job/evaluator` for the same check in CI.

## Monitor QuakeShift

```powershell
python -m pip install -r monitoring/requirements.txt
python -m monitoring.host_energy
```

From another terminal, apply `kubectl apply -k k8s/monitoring/prometheus` and `kubectl apply -k k8s/monitoring/grafana`. Run `kubectl -n quakeshift port-forward svc/grafana 3000:3000` and open the QuakeShift dashboard.

Prometheus reaches the host exporter at `host.docker.internal:9105` on Docker Desktop. For other setups, update the host target in [prometheus.yml](k8s/monitoring/prometheus/prometheus.yml). CodeCarbon runs on the laptop outside the cluster and estimates host CPU, GPU, and RAM energy in machine mode. Picker and backfill energy are estimated from their pod CPU time as a share of host busy CPU time. [Measurement boundary](docs/adr/008-measurement-and-monitoring.md)

## Compare processing modes

Deploy the pipeline, carbon services, and monitoring to a separate `kind` cluster named `quakeshift-experiments`. Load the same local images there and keep the host exporter running. From the repo root, run `python -m scripts.compare_replays`. It clears the results tables in that experiment cluster between runs and saves each score to `results_api/replay_results.json`. Rebuild the results API to show the scores in the console.

Each trial plays the full clip at original speed under the same simulated grid. The earthquake trials observe 200 seconds at 360 gCO₂e/kWh and 80 at 110, including time for backfill. Host readings include other activity on the laptop. CPU shares give separate estimates for QuakeShift's cluster pods and for pickers plus backfill. Cloud cost uses observed picker CPU time and an illustrative €0.045 per CPU-hour.

For the quiet Tyrol comparison, keep the host exporter running and use the same experiment cluster.

```powershell
docker build -f ingestor/Dockerfile --build-arg QUIET_REPLAY=true -t quakeshift-ingestor:quiet .
kind load docker-image quakeshift-ingestor:quiet --name quakeshift-experiments
python -m scripts.compare_replays --clip tyrol_quiet --repeat 2
```

The nine stations supplied 468 windows from 30 October 2024, 02:20–02:29:30 UTC. EMSC showed no event within 1.5° of the Tyrol reference location for the interval plus one minute on either side. Each trial measures seven dirty minutes and three clean minutes. The report estimates picker and backfill emissions separately for each period and keeps the host total alongside them.

Pass `tyrol_small`, `pillersee_25`, `cagli`, or `visso` to `python scripts/download_replay.py` to download an additional recording. To compare modes on the first three, build the optional image and select a clip.

```powershell
docker build -f ingestor/Dockerfile --build-arg SMALL_REPLAY=true -t quakeshift-ingestor:small .
kind load docker-image quakeshift-ingestor:small --name quakeshift-experiments
python -m scripts.compare_replays --clip cagli --output "$env:TEMP/quakeshift-cagli.json"
```

Run the comparison again with `--mode always_balanced` to add a Balanced run to the same output file. For events found by backfill, the output reports the time from the first P-wave pick to when the event was saved.

For Visso, build the ingestor with `--build-arg EDGE_REPLAY=true` and pass `visso` to `python -m ingestor.send`. Compare the saved station picks with the [reviewed INGV arrivals](https://webservices.ingv.it/fdsnws/event/1/query?eventid=34956701&includearrivals=true).

## CI/CD

[GitHub Actions](.github/workflows/ci.yml) lints and tests changes. On `main`, it also builds the images, deploys them to a fresh kind cluster, and checks Umbertide with a picker restart. Passing images are published to GitHub Container Registry with the commit hash.

## Run the carbon signal locally

Build and deploy `carbon-signal` to `kind` (defaults to the repeatable 6-step `scenario`; set `CARBON_SOURCE=energy-charts` for the live European grid feed):

```powershell
docker build -t quakeshift-carbon-signal:local carbon_signal
kind load docker-image quakeshift-carbon-signal:local --name quakeshift
kubectl --context kind-quakeshift apply -f k8s/carbon-signal/
kubectl --context kind-quakeshift -n quakeshift rollout status deployment/carbon-signal --timeout=120s
kubectl --context kind-quakeshift -n quakeshift port-forward svc/carbon-signal 8001:8001
```

Then open `http://localhost:8001/intensity` or `http://localhost:8001/forecast?hours=24`.

## Run the carbon controller locally

With PostgreSQL, `carbon-signal`, and either `k8s/pickers/` (or lightweight [mock pickers](k8s/carbon-controller/templates/mock-pickers.yaml)) running in `kind`, deploy `carbon-controller` with least-privilege RBAC:

```powershell
docker build -t quakeshift-carbon-controller:local carbon_controller
kind load docker-image quakeshift-carbon-controller:local --name quakeshift
kubectl --context kind-quakeshift apply -f k8s/carbon-controller/
kubectl --context kind-quakeshift -n quakeshift rollout status deployment/carbon-controller --timeout=120s
kubectl --context kind-quakeshift -n quakeshift port-forward svc/carbon-controller 8002:8002
```

Check status (`http://localhost:8002/status`), apply a manual override (`POST /override`), clear it (`DELETE /override`), or adjust bands/cooldown (`PUT /thresholds`).

## Documentation

- [Project checklist](CHECKLIST.md) for shared tasks and presentation milestones
- [Interface contracts](CONTRACTS.md): Kafka topics/schemas, PostgreSQL DDL, HTTP APIs, K8s conventions, and latency/deduplication definitions
- [Architecture](ARCHITECTURE.md): specification, use cases, components, sequence, data model, and deployment diagrams
- [Architecture decisions (ADRs)](ARCHITECTURE.md#4-architecture-decisions): design choices, alternatives, and sustainability trade-offs
- [Diagram editing guide](docs/architecture/README.md): Draw.io and PlantUML sources and export instructions
- [Results](RESULTS.md): measured requirements, carbon per station-hour (SCI) and limitations
- [Local vs server deployment](DEPLOYMENT_COMPARISON.md): deployment trade-offs and the local-first rationale

## Team members

- Morgan Nihlmar (`mnihl`)
- Cristian Vortolomei (`cristianvortolomei`)
