# ADR-009: GitHub Actions with a temporary kind cluster

**Status:** Accepted · **Use cases:** all

## Context

The project needs automated tests, builds, deployment, and a repeatable replay.

## Decision

- GitHub-hosted runners lint and test pull requests and pushes to `main`. The workflow downloads the Umbertide recording for the picker tests.
- On `main`, GitHub builds the Docker images and deploys them to a fresh kind cluster. The replay check stops the balanced picker and verifies that its replacement reads all 78 windows and the API returns the expected event once.
- After the replay passes, GitHub publishes the tested images to GitHub Container Registry with the commit hash.

## Alternatives

| Option | Why not |
| --- | --- |
| Self-hosted runner | Deploys to our laptop cluster and requires keeping the runner online. |
| Deploy by hand | Each person has to repeat the build and deployment sequence. |

## Consequences

- Each deployment test starts with fresh Kafka and PostgreSQL data.
- Published images are traceable to a commit. Updating the local demo cluster remains a separate step.

## Sustainability

The full deployment check runs on `main` with one three-minute clip and one active picker.
