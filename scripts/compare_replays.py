"""Compare replay modes on the dedicated quakeshift-experiments kind cluster."""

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
from scripts.download_replay import CLIPS, EDGE_REPLAY, QUIET_REPLAY, RECOVERY_REPLAYS, SMALL_REPLAY

CONTEXT = "kind-quakeshift-experiments"
NAMESPACE = "quakeshift"
MODES = ("carbon_aware", "always_performance", "always_eco")
PROFILES = ("eco", "balanced", "performance")
CORE = {
    "IV": "IV.ATVO,IV.ATMI,IV.ATFO",
    "OE": "OE.SQTA,OE.MOTA,OE.WATA,OE.FETA",
}
WINDOWS = {"IV": 78, "OE": 117}
EXTRA_IMAGES = {QUIET_REPLAY: "quiet", **dict.fromkeys(RECOVERY_REPLAYS, "small")}
DIRTY_INTENSITY, CLEAN_INTENSITY = 360, 110
EUR_PER_CPU_HOUR = 0.045
RESULTS = Path(__file__).resolve().parents[1] / "results_api/replay_results.json"
CLUSTER_CPU = 'container_cpu_usage_seconds_total{namespace="quakeshift",container!="",container!="POD"}'
PICKER_CPU = 'container_cpu_usage_seconds_total{namespace="quakeshift",container=~"picker|backfill"}'


def kubectl(*args, data=None, timeout=210):
    return subprocess.run(
        ["kubectl", "--context", CONTEXT, "-n", NAMESPACE, *args],
        input=data, text=True, encoding="utf-8", stdout=subprocess.PIPE, check=True, timeout=timeout,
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
    if replicas == 0:
        wait_for(f"{name} pods to stop", lambda: not kubectl("get", "pods", "-l", f"app={name}", "-o", "name").strip(), 60)


def configure_signal(dirty_seconds):
    scenario = {"zone": "AT", "step_seconds": dirty_seconds, "points": [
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
    return kwh * min(cpu_seconds / host_cpu_seconds, 1)


def energy_metrics(start, end, dirty_seconds, clean_seconds):
    duration = dirty_seconds + clean_seconds
    phases = {}
    for name, seconds, intensity, finish in (
        ("dirty", dirty_seconds, DIRTY_INTENSITY, start + dirty_seconds),
        ("clean", clean_seconds, CLEAN_INTENSITY, end),
    ):
        host = increase("quakeshift_host_energy_kwh_total", seconds, finish)
        picker_cpu = increase(PICKER_CPU, seconds, finish)
        host_cpu = increase("quakeshift_host_cpu_busy_seconds_total", seconds, finish)
        picker = allocate_energy(host, picker_cpu, host_cpu)
        phases[name] = {
            "host_energy_kwh": host,
            "host_emissions_gco2e": host * intensity if host is not None else None,
            "estimated_picker_energy_kwh": picker,
            "estimated_picker_emissions_gco2e": picker * intensity if picker is not None else None,
        }

    def total(field):
        values = [phase[field] for phase in phases.values()]
        return sum(values) if None not in values else None

    picker_cpu = increase(PICKER_CPU, duration, end)
    cluster_cpu = increase(CLUSTER_CPU, duration, end)
    host_cpu = increase("quakeshift_host_cpu_busy_seconds_total", duration, end)
    metrics = {
        field: total(field) for field in phases["dirty"]
    } | {
        "estimated_cluster_energy_kwh": allocate_energy(total("host_energy_kwh"), cluster_cpu, host_cpu),
        "estimated_cost_eur": round(picker_cpu / 3600 * EUR_PER_CPU_HOUR, 7) if picker_cpu is not None else None,
    }
    return {
        **{field: round(value, 9) if value is not None else None for field, value in metrics.items()},
        "picker_emissions_by_phase_gco2e": {
            name: round(value, 9) if (value := phase["estimated_picker_emissions_gco2e"]) is not None else None
            for name, phase in phases.items()
        },
    }


def prepare_replay(clip, profile):
    network = CLIPS[clip]["network"]
    scale("carbon-controller", 0)
    for other_profile in PROFILES:
        scale(f"picker-{other_profile}", 0)
    kubectl("delete", "jobs", "-l", "app=backfill", "--ignore-not-found")
    sql("TRUNCATE events, association_picks, profile_changes, backfill_periods RESTART IDENTITY")
    kubectl("patch", "configmap/picker-config", "--type=merge", "-p",
            json.dumps({"data": {"CORE_STATIONS": CORE[network], "REPLAY_CLIP": clip}}))
    scale(f"picker-{profile}", 1)


def start_replay(clip, label, tag):
    pod = f"replay-{clip}-{label}".replace("_", "-")
    kubectl("delete", "pod", pod, "--ignore-not-found")
    kubectl("run", pod, f"--image=quakeshift-ingestor:{tag}", "--image-pull-policy=Never", "--restart=Never",
            "--env=KAFKA_BOOTSTRAP=kafka.quakeshift.svc:9092", "--command", "--", "python", "-m", "ingestor.send", clip)
    return pod


def trial(clip, mode, repeat, dirty_seconds, clean_seconds):
    print(f"Starting {clip} {mode}, run {repeat}", flush=True)
    network = CLIPS[clip]["network"]
    first_profile = "eco" if mode == "carbon_aware" else mode.removeprefix("always_")
    prepare_replay(clip, first_profile)
    start = start_signal()
    if mode == "carbon_aware":
        kubectl("scale", "deployment/carbon-controller", "--replicas=1")

    pod = start_replay(clip, mode, EXTRA_IMAGES.get(clip, "local"))
    duration = dirty_seconds + clean_seconds
    kubectl("wait", f"pod/{pod}", "--for=jsonpath={.status.phase}=Succeeded",
            f"--timeout={duration}s", timeout=duration + 15)
    end = start + duration
    finished = kubectl("get", f"pod/{pod}", "-o", "jsonpath={.status.containerStatuses[0].state.terminated.finishedAt}")
    if datetime.fromisoformat(finished).timestamp() > end:
        raise RuntimeError("Replay finished outside the observation window")
    replay_logs = logs(pod)
    windows = next(log["windows"] for log in replay_logs if log.get("event") == "done")
    expected_windows = 468 if clip == QUIET_REPLAY else WINDOWS[network]
    if windows != expected_windows:
        raise RuntimeError(f"Expected {expected_windows} windows for {clip}, got {windows}")
    wait_for("live picker offsets", lambda: caught_up("live-pickers", "waveforms"), 45)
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
    replay_offset = None
    if clip in RECOVERY_REPLAYS:
        replay_offset = next(
            (log["replay_offset_s"] for log in replay_logs if log.get("event") == "replay_started"), None,
        )
    result = {
        **evaluate(clip, events, replay_offset_s=replay_offset),
        **energy_metrics(start, end, dirty_seconds, clean_seconds),
        "mode": mode,
        "windows": windows,
        "backfill": backfill,
        "started_at": datetime.fromtimestamp(start, timezone.utc).isoformat(),
        "observation_s": duration,
    }
    if clip == QUIET_REPLAY:
        boosts = int(sql("SELECT count(*) FROM profile_changes WHERE reason = 'aftershock_boost'"))
        if events or boosts:
            raise RuntimeError(f"Quiet replay produced {len(events)} detections and {boosts} aftershock boosts")
        if result["estimated_picker_emissions_gco2e"] is None:
            raise RuntimeError("Quiet replay is missing energy samples")
        result.update(repeat=repeat, aftershock_boosts=boosts)
    if clip in RECOVERY_REPLAYS:
        result["study"] = "backfill_recovery"
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    clips = [clip for clip in CLIPS if clip != EDGE_REPLAY]
    parser.add_argument("--clip", choices=clips)
    parser.add_argument("--mode", choices=(*MODES, "always_balanced"))
    parser.add_argument("--repeat", type=int, choices=range(1, 4), default=1)
    parser.add_argument("--resume", action="store_true", help="Skip runs already saved to the output file")
    parser.add_argument("--output", type=Path, default=RESULTS)
    args = parser.parse_args()
    # Only this dedicated cluster's replay tables are cleared between trials.
    results = json.loads(args.output.read_text(encoding="utf-8")) if args.output.exists() else []
    clips = (args.clip,) if args.clip else [clip for clip in clips if clip not in EXTRA_IMAGES]
    for clip in clips:
        quiet = clip == QUIET_REPLAY
        dirty, clean = (420, 180) if quiet else (200, 80)
        configure_signal(dirty)
        # Quiet and tyrol_small compare performance against carbon-aware by default; pass --mode for eco or balanced.
        modes = ("always_performance", "carbon_aware") if clip in (QUIET_REPLAY, SMALL_REPLAY) else MODES
        if args.mode:
            modes = (args.mode,)
        for repeat in range(1, args.repeat + 1):
            order = modes if repeat % 2 else reversed(modes)
            for mode in order:
                key = (clip, mode, repeat)
                others = [row for row in results if (row["clip"], row["mode"], row.get("repeat", 1)) != key]
                if args.resume and len(others) != len(results):
                    continue
                result = trial(clip, mode, repeat, dirty, clean)
                if args.repeat > 1:
                    result["repeat"] = repeat
                results = others + [result]
                args.output.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
                print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
