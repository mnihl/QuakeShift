"""Run the three replay modes on the dedicated quakeshift-experiments kind cluster."""

import argparse
import json
import math
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlencode

from evaluator.__main__ import clip_bounds, evaluate
from scripts.check_replay import wait_for
from scripts.download_replay import CLIPS

CONTEXT = "kind-quakeshift-experiments"
NAMESPACE = "quakeshift"
MODES = ("carbon_aware", "always_performance", "always_eco")
PROFILES = ("eco", "balanced", "performance")
CORE = {
    "umbertide": "IV.ATVO,IV.ATMI,IV.ATFO",
    "tyrol": "OE.SQTA,OE.MOTA,OE.WATA,OE.FETA",
}
WINDOWS = {"umbertide": 78, "tyrol": 117}
DIRTY_SECONDS, CLEAN_SECONDS = 200, 80
DIRTY_INTENSITY, CLEAN_INTENSITY = 360, 110
EUR_PER_CPU_HOUR = 0.045
RESULTS = Path(__file__).resolve().parents[1] / "results_api/replay_results.json"
CLUSTER_CPU = 'container_cpu_usage_seconds_total{namespace="quakeshift",container!="",container!="POD"}'
PICKER_CPU = 'container_cpu_usage_seconds_total{namespace="quakeshift",container=~"picker|backfill"}'


def kubectl(*args, data=None):
    return subprocess.run(
        ["kubectl", "--context", CONTEXT, "-n", NAMESPACE, *args],
        input=data, text=True, encoding="utf-8", stdout=subprocess.PIPE, check=True, timeout=210,
    ).stdout


def service(name, port, path, **parameters):
    raw = f"/api/v1/namespaces/{NAMESPACE}/services/{name}:{port}/proxy{path}"
    return json.loads(kubectl("get", "--raw", raw + ("?" + urlencode(parameters) if parameters else "")))


def sql(statement):
    return kubectl("exec", "postgres-0", "--", "psql", "-U", "quakeshift", "-d", "quakeshift",
                   "-At", "-v", "ON_ERROR_STOP=1", "-c", statement).strip()


def scale(name, replicas):
    kubectl("scale", f"deployment/{name}", f"--replicas={replicas}")
    kubectl("rollout", "status", f"deployment/{name}", "--timeout=150s")


def configure_signal():
    scenario = {"zone": "AT", "step_seconds": DIRTY_SECONDS, "points": [
        {"intensity_gco2_kwh": DIRTY_INTENSITY}, {"intensity_gco2_kwh": CLEAN_INTENSITY},
    ]}
    kubectl("apply", "-f", "-", data=json.dumps({
        "apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "experiment-signal"},
        "data": {"scenario.json": json.dumps(scenario)},
    }))
    kubectl("patch", "deployment/carbon-signal", "--type=strategic", "-p", json.dumps({
        "spec": {"template": {"spec": {
            "volumes": [{"name": "experiment-signal", "configMap": {"name": "experiment-signal"}}],
            "containers": [{
                "name": "carbon-signal",
                "env": [{"name": "CARBON_SCENARIO_FILE", "value": "/experiment/scenario.json"}],
                "volumeMounts": [{"name": "experiment-signal", "mountPath": "/experiment"}],
            }],
        }}},
    }))
    kubectl("set", "env", "deployment/carbon-controller", "RECONCILE_INTERVAL_SECONDS=10", "COOLDOWN_SECONDS=0")


def start_signal():
    kubectl("rollout", "restart", "deployment/carbon-signal")
    kubectl("rollout", "status", "deployment/carbon-signal", "--timeout=90s")
    pods = json.loads(kubectl("get", "pods", "-l", "app=carbon-signal", "-o", "json"))["items"]
    return max(
        datetime.fromisoformat(container["state"]["running"]["startedAt"]).timestamp()
        for pod in pods if "deletionTimestamp" not in pod["metadata"]
        for container in pod["status"].get("containerStatuses", []) if container["ready"]
    )


def caught_up(group, topic):
    output = kubectl("exec", "kafka-0", "--", "/opt/kafka/bin/kafka-consumer-groups.sh",
                     "--bootstrap-server", "kafka:9092", "--describe", "--group", group)
    offsets = [row[3:5] for line in output.splitlines() if (row := line.split())[:2] == [group, topic]]
    return bool(offsets) and all((int(offset) if offset.isdigit() else 0) == int(end) for offset, end in offsets)


def increase(metric, seconds, timestamp):
    query = f"sum(increase({metric}[{seconds}s]))"
    result = service("prometheus", "http", "/api/v1/query", query=query, time=timestamp)["data"]["result"]
    if result:
        value = float(result[0]["value"][1])
        return value if math.isfinite(value) else None
    return None


def logs(target):
    return [json.loads(line) for line in kubectl("logs", target).splitlines() if line.startswith("{")]


def allocate_energy(kwh, cpu_seconds, host_cpu_seconds):
    if kwh is None or cpu_seconds is None or not host_cpu_seconds:
        return None
    return round(kwh * min(cpu_seconds / host_cpu_seconds, 1), 7)


def energy_metrics(start, end):
    dirty_end = start + DIRTY_SECONDS
    duration = DIRTY_SECONDS + CLEAN_SECONDS
    host = 'quakeshift_host_energy_kwh_total'
    dirty = increase(host, DIRTY_SECONDS, dirty_end)
    clean = increase(host, CLEAN_SECONDS, end)
    picker_cpu = increase(PICKER_CPU, duration, end)
    cluster_cpu = increase(CLUSTER_CPU, duration, end)
    host_cpu = increase("quakeshift_host_cpu_busy_seconds_total", duration, end)
    kwh = dirty + clean if dirty is not None and clean is not None else None
    return {
        "host_energy_kwh": round(kwh, 7) if kwh is not None else None,
        "host_emissions_gco2e": round(dirty * DIRTY_INTENSITY + clean * CLEAN_INTENSITY, 5) if kwh is not None else None,
        "estimated_cluster_energy_kwh": allocate_energy(kwh, cluster_cpu, host_cpu),
        "estimated_picker_energy_kwh": allocate_energy(kwh, picker_cpu, host_cpu),
        "estimated_cost_eur": round(picker_cpu / 3600 * EUR_PER_CPU_HOUR, 7) if picker_cpu is not None else None,
    }


def trial(clip, mode):
    print(f"Starting {clip} {mode}", flush=True)
    scale("carbon-controller", 0)
    for profile in PROFILES:
        scale(f"picker-{profile}", 0)
    kubectl("delete", "jobs", "-l", "app=backfill", "--ignore-not-found")
    sql("TRUNCATE events, association_picks, profile_changes, backfill_periods RESTART IDENTITY")
    kubectl("patch", "configmap/picker-config", "--type=merge", "-p",
            json.dumps({"data": {"CORE_STATIONS": CORE[clip], "REPLAY_CLIP": clip}}))
    scale("picker-performance" if mode == "always_performance" else "picker-eco", 1)
    start = start_signal()
    if mode == "carbon_aware":
        kubectl("scale", "deployment/carbon-controller", "--replicas=1")

    pod = f"replay-{clip}-{mode.replace('_', '-')}"
    kubectl("delete", "pod", pod, "--ignore-not-found")
    kubectl("run", pod, "--image=quakeshift-ingestor:local", "--image-pull-policy=Never", "--restart=Never",
            "--env=KAFKA_BOOTSTRAP=kafka.quakeshift.svc:9092", "--command", "--", "python", "-m", "ingestor.send", clip)
    kubectl("wait", f"pod/{pod}", "--for=jsonpath={.status.phase}=Succeeded", "--timeout=200s")
    windows = next(log["windows"] for log in logs(pod) if log.get("event") == "done")
    if windows != WINDOWS[clip]:
        raise RuntimeError(f"Expected {WINDOWS[clip]} windows for {clip}, got {windows}")
    wait_for("live picker offsets", lambda: caught_up("live-pickers", "waveforms"), 45)
    end = start + DIRTY_SECONDS + CLEAN_SECONDS
    backfill = None
    if mode == "carbon_aware":
        job = wait_for("completed backfill", lambda: sql(
            "SELECT job_name FROM backfill_periods WHERE status = 'done' ORDER BY id LIMIT 1"
        ), 120)
        kubectl("wait", f"job/{job}", "--for=condition=complete", "--timeout=45s")
        completed = kubectl("get", f"job/{job}", "-o", "jsonpath={.status.completionTime}")
        if datetime.fromisoformat(completed).timestamp() > end:
            raise RuntimeError("Backfill finished outside the observation window")
        job_logs = logs(f"job/{job}")
        backfill = {
            "windows": sum("window_id" in log for log in job_logs),
            "picks": next(log["total_picks"] for log in job_logs if log.get("event") == "done"),
        }
        if not backfill["windows"]:
            raise RuntimeError("Backfill reported success without processing any waveform windows")
    wait_for("associator offsets", lambda: caught_up("associator", "picks"), 45)

    time.sleep(max(0, end + 10 - time.time()))
    lower, upper = clip_bounds(clip)
    events = service("results-api", "http", "/events", since=lower.isoformat(), until=upper.isoformat())
    return {
        **evaluate(clip, events),
        **energy_metrics(start, end),
        "mode": mode,
        "windows": windows,
        "backfill": backfill,
        "started_at": datetime.fromtimestamp(start, timezone.utc).isoformat(),
        "observation_s": DIRTY_SECONDS + CLEAN_SECONDS,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--clip", choices=CLIPS)
    parser.add_argument("--mode", choices=MODES)
    parser.add_argument("--output", type=Path, default=RESULTS)
    args = parser.parse_args()
    # Only this dedicated cluster's replay tables are cleared between trials.
    configure_signal()
    results = json.loads(args.output.read_text(encoding="utf-8")) if args.output.exists() else []
    for clip in (args.clip,) if args.clip else CLIPS:
        for mode in (args.mode,) if args.mode else MODES:
            result = trial(clip, mode)
            results = [row for row in results if (row["clip"], row["mode"]) != (clip, mode)]
            results.append(result)
            args.output.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
            print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
