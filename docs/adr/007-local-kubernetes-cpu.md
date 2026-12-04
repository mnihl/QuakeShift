# ADR-007: Containers on local Kubernetes, CPU only

**Status:** Accepted · **Use cases:** all

## Context

The course requires deployment on Kubernetes and asks us to justify the deployment strategy (containers vs serverless, region, autoscaling). We have two laptops with about 16 GB RAM and no GPU, and no cloud budget.

## Decision

- Package every service as a **container** and run it on a **local Kubernetes cluster** (kind, minikube as a fallback).
- Base all Python containers on **`python:3.11-slim`** (Debian slim, `glibc`) with CPU-only PyTorch wheels (`torch==2.15.0+cpu`) and pre-cached SeisBench weights.
- Use **CPUs only**. All models run on CPU.
- **Region:** the cluster runs where the laptops are, in Austria, so the carbon signal uses the Austrian grid (zone `AT`). On a cloud cluster we would pick a low-carbon European region such as AWS `eu-north-1` (Stockholm), which stays close to the EIDA stations.
- Long-running services (ingestor, pickers, associator, API, controller, Kafka, PostgreSQL) are **Deployments/StatefulSets**. Back-fill and evaluation are **Jobs**.
- Scaling is done by the carbon controller (ADR-004, ADR-005), not by a separate autoscaler, so two controllers never change the same Deployment.

## Alternatives

| Option | Why not |
| --- | --- |
| Serverless functions | The pickers read a continuous stream and keep a model loaded. Repeated cold starts would consume part of the 60 s budget. |
| Docker Compose | Simpler, but has no Deployments or scaling API, so no real dynamic redeployment. |
| Managed cloud Kubernetes | Costs money and is not needed to show the behaviour. We could choose a low-carbon region there, which we cannot do locally. |
| GPU nodes | We have none; the models are small enough for CPU. |
| Alpine Linux (`python:3.11-alpine`) | Smaller base image, but uses `musl libc` instead of `glibc`. PyTorch, SciPy, ObsPy, and `confluent-kafka` ship `manylinux` (`glibc`) wheels; Alpine would fail or compile C/Fortran extensions from source (slower builds, often larger final images). |

## Consequences

- ✅ Free, runs on our own machines, same manifests would work on a cloud cluster.
- ✅ Full access to the Kubernetes API for redeployment.
- ❌ One machine is a single point of failure; no high availability.
- ❌ Laptops sleep and are shared with other work, so long experiments need care.

## Sustainability

We use hardware we already own. The work stays on the laptop, and the controller can shift backfill to a cleaner time. The replay scenario supplies simulated grid intensity for the emissions comparison. [Measurement boundary](008-measurement-and-monitoring.md)
