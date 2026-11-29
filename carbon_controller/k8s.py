"""Minimal Kubernetes REST API client for scaling picker Deployments and managing backfill Jobs."""

import json
import os
import ssl
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

SA_DIR = Path("/var/run/secrets/kubernetes.io/serviceaccount")


class K8sClient:
    """Speaks directly to the in-cluster Kubernetes API using the mounted ServiceAccount."""

    def __init__(self, namespace: str | None = None, api_url: str | None = None, token: str | None = None, ca_file: str | None = None):
        self.namespace = namespace or os.environ.get("K8S_NAMESPACE", "quakeshift")
        host = os.environ.get("KUBERNETES_SERVICE_HOST", "kubernetes.default.svc")
        port = os.environ.get("KUBERNETES_SERVICE_PORT", "443")
        self.api_url = (api_url or f"https://{host}:{port}").rstrip("/")
        self._token = token
        self._ca_file = ca_file or (str(SA_DIR / "ca.crt") if (SA_DIR / "ca.crt").exists() else None)

    def _headers(self, content_type: str = "application/json") -> dict[str, str]:
        token = self._token if self._token is not None else (SA_DIR / "token").read_text(encoding="utf-8").strip()
        return {"Authorization": f"Bearer {token}", "Content-Type": content_type, "Accept": "application/json"}

    def _request(self, method: str, path: str, body: dict | None = None, content_type: str = "application/json") -> dict:
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = Request(f"{self.api_url}{path}", data=data, headers=self._headers(content_type), method=method)
        ctx = ssl.create_default_context(cafile=self._ca_file) if self._ca_file else None
        with urlopen(req, timeout=10, context=ctx) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def get_deployment_status(self, name: str) -> tuple[int, int]:
        doc = self._request("GET", f"/apis/apps/v1/namespaces/{self.namespace}/deployments/{name}")
        desired = int(doc.get("spec", {}).get("replicas", 0) or 0)
        ready = int(doc.get("status", {}).get("readyReplicas", 0) or 0)
        return desired, ready

    def scale_deployment(self, name: str, replicas: int) -> None:
        self._request(
            "PATCH",
            f"/apis/apps/v1/namespaces/{self.namespace}/deployments/{name}/scale",
            body={"spec": {"replicas": int(replicas)}},
            content_type="application/merge-patch+json",
        )

    def wait_deployment_ready(self, name: str, replicas: int, *, timeout_s: float = 90.0, poll_s: float = 2.0) -> bool:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() <= deadline:
            _, ready = self.get_deployment_status(name)
            if ready >= replicas:
                return True
            time.sleep(poll_s)
        return False

    def create_backfill_job(self, period_id: int, start_iso: str, end_iso: str, *, image: str | None = None) -> str:
        job_name = f"backfill-{period_id}"
        picker_image = image or os.environ.get("PICKER_IMAGE", "quakeshift-pickers:local")
        pull_policy = os.environ.get("IMAGE_PULL_POLICY", "Never")
        kafka = os.environ.get("KAFKA_BOOTSTRAP", "kafka.quakeshift.svc:9092")
        manifest = {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {
                "name": job_name,
                "namespace": self.namespace,
                "labels": {
                    "app": "backfill",
                    "app.kubernetes.io/component": "backfill",
                    "quakeshift/profile": "performance",
                },
            },
            "spec": {
                "ttlSecondsAfterFinished": 3600,
                "backoffLimit": 2,
                "template": {
                    "metadata": {
                        "labels": {
                            "app": "backfill",
                            "app.kubernetes.io/component": "backfill",
                            "quakeshift/profile": "performance",
                        }
                    },
                    "spec": {
                        "restartPolicy": "OnFailure",
                        "containers": [
                            {
                                "name": "backfill",
                                "image": picker_image,
                                "imagePullPolicy": pull_policy,
                                "env": [
                                    {"name": "KAFKA_BOOTSTRAP", "value": kafka},
                                    {"name": "PICKER_MODE", "value": "backfill"},
                                    {"name": "BACKFILL_START", "value": start_iso},
                                    {"name": "BACKFILL_END", "value": end_iso},
                                    {"name": "OMP_NUM_THREADS", "value": "2"},
                                ],
                                "resources": {
                                    "requests": {"cpu": "750m", "memory": "768Mi"},
                                    "limits": {"cpu": "1500m", "memory": "1536Mi"},
                                },
                            }
                        ],
                    },
                },
            },
        }
        try:
            self._request("POST", f"/apis/batch/v1/namespaces/{self.namespace}/jobs", body=manifest)
        except HTTPError as err:
            if err.code != 409:  # Already exists from a prior reconcile tick.
                raise
        return job_name

    def get_job_status(self, job_name: str) -> str:
        try:
            doc = self._request("GET", f"/apis/batch/v1/namespaces/{self.namespace}/jobs/{job_name}")
        except HTTPError as err:
            if err.code == 404:
                return "missing"
            raise
        status = doc.get("status", {})
        if int(status.get("succeeded", 0) or 0) >= 1:
            return "succeeded"
        if int(status.get("failed", 0) or 0) >= int(doc.get("spec", {}).get("backoffLimit", 2)) + 1:
            return "failed"
        return "running"
