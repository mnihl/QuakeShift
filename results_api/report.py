"""Publish measured replay comparisons and current event counts."""

import json
from datetime import datetime, timezone
from pathlib import Path
from statistics import median

from prometheus_client.core import GaugeMetricFamily

RESULTS_PATH = Path(__file__).with_name("replay_results.json")
MODES = {"actual": "carbon_aware", "always_performance": "always_performance", "always_eco": "always_eco"}
CLIP_STATIONS = {
    "umbertide": 6,
    "cagli": 6,
    "visso": 6,
    "tyrol": 9,
    "tyrol_quiet": 9,
    "tyrol_small": 9,
    "pillersee_25": 9,
}


def read_replay_results():
    return json.loads(RESULTS_PATH.read_text(encoding="utf-8"))


def _sum_if_measured(rows, field):
    values = [row.get(field) for row in rows]
    return round(sum(values), 7) if values and None not in values else None


def _mean(values):
    clean = [v for v in values if v is not None]
    return sum(clean) / len(clean) if clean else None


def _ratio(numerator, denominator, digits=6):
    if numerator is None or not denominator:
        return None
    return round(numerator / denominator, digits)


def _pct_reduction(baseline, actual):
    if baseline is None or actual is None or baseline <= 0:
        return None
    return round(100.0 * (baseline - actual) / baseline, 1)


def _station_hours(row):
    stations = CLIP_STATIONS.get(row.get("clip"))
    obs = row.get("observation_s")
    if not stations or not obs:
        return None
    return round(stations * obs / 3600.0, 6)


def _normalize_run(row):
    stations = CLIP_STATIONS.get(row.get("clip"))
    sh = _station_hours(row)
    latency = row.get("pipeline_latency_s") or {}
    phase = row.get("picker_emissions_by_phase_gco2e") or {}
    backfill = row.get("backfill") or {}
    picker_kwh = row.get("estimated_picker_energy_kwh")
    return {
        "clip": row.get("clip"),
        "mode": row.get("mode"),
        "repeat": row.get("repeat"),
        "station_count": stations,
        "observation_s": row.get("observation_s"),
        "station_hours": sh,
        "windows": row.get("windows"),
        "recall_pct": round(row["recall"] * 100.0, 1) if row.get("recall") is not None else None,
        "precision_pct": round(row["precision"] * 100.0, 1) if row.get("precision") is not None else None,
        "live_recall_pct": round(row["live_recall"] * 100.0, 1) if row.get("live_recall") is not None else None,
        "latency_p95_s": latency.get("p95"),
        "latency_median_s": latency.get("median"),
        "latency_max_s": latency.get("max"),
        "host_energy_kwh": row.get("host_energy_kwh"),
        "host_emissions_gco2e": row.get("host_emissions_gco2e"),
        "host_gco2e_per_station_hour": _ratio(row.get("host_emissions_gco2e"), sh),
        "estimated_cluster_energy_kwh": row.get("estimated_cluster_energy_kwh"),
        "estimated_picker_energy_kwh": picker_kwh,
        "picker_mwh_per_station_hour": _ratio(picker_kwh * 1e6 if picker_kwh is not None else None, sh, digits=4),
        "estimated_picker_emissions_gco2e": row.get("estimated_picker_emissions_gco2e"),
        "picker_gco2e_per_station_hour": _ratio(row.get("estimated_picker_emissions_gco2e"), sh),
        "dirty_picker_gco2e": phase.get("dirty"),
        "dirty_picker_gco2e_per_station_hour": _ratio(phase.get("dirty"), sh),
        "clean_picker_gco2e": phase.get("clean"),
        "clean_picker_gco2e_per_station_hour": _ratio(phase.get("clean"), sh),
        "estimated_cost_eur": row.get("estimated_cost_eur"),
        "cost_eur_per_station_hour": _ratio(row.get("estimated_cost_eur"), sh, digits=7),
        "backfill_windows": backfill.get("windows"),
        "backfill_picks": backfill.get("picks"),
        "aftershock_boosts": row.get("aftershock_boosts"),
    }


def _summarize_quiet(quiet_runs):
    normalized = [_normalize_run(row) for row in quiet_runs]
    by_mode = {}
    for mode in ("carbon_aware", "always_performance", "always_eco"):
        subset = [row for row in normalized if row["mode"] == mode]
        if not subset:
            continue
        by_mode[mode] = {
            "runs": len(subset),
            "station_count": subset[0]["station_count"],
            "observation_s": subset[0]["observation_s"],
            "station_hours": subset[0]["station_hours"],
            "picker_emissions_gco2e": _mean([r["estimated_picker_emissions_gco2e"] for r in subset]),
            "picker_gco2e_per_station_hour": _mean([r["picker_gco2e_per_station_hour"] for r in subset]),
            "dirty_picker_gco2e": _mean([r["dirty_picker_gco2e"] for r in subset]),
            "dirty_picker_gco2e_per_station_hour": _mean([r["dirty_picker_gco2e_per_station_hour"] for r in subset]),
            "clean_picker_gco2e": _mean([r["clean_picker_gco2e"] for r in subset]),
            "clean_picker_gco2e_per_station_hour": _mean([r["clean_picker_gco2e_per_station_hour"] for r in subset]),
            "host_emissions_gco2e": _mean([r["host_emissions_gco2e"] for r in subset]),
            "host_gco2e_per_station_hour": _mean([r["host_gco2e_per_station_hour"] for r in subset]),
            "estimated_picker_energy_kwh": _mean([r["estimated_picker_energy_kwh"] for r in subset]),
            "picker_mwh_per_station_hour": _mean([r["picker_mwh_per_station_hour"] for r in subset]),
            "estimated_cost_eur": _mean([r["estimated_cost_eur"] for r in subset]),
            "cost_eur_per_station_hour": _mean([r["cost_eur_per_station_hour"] for r in subset]),
            "backfill_windows": _mean([r["backfill_windows"] for r in subset]),
            "aftershock_boosts": sum(r["aftershock_boosts"] or 0 for r in subset),
        }
    ca = by_mode.get("carbon_aware", {})
    perf = by_mode.get("always_performance", {})
    return {
        "modes": by_mode,
        "runs": normalized,
        "savings_vs_always_performance": {
            "picker_emissions_pct": _pct_reduction(perf.get("picker_emissions_gco2e"), ca.get("picker_emissions_gco2e")),
            "dirty_picker_emissions_pct": _pct_reduction(perf.get("dirty_picker_gco2e"), ca.get("dirty_picker_gco2e")),
            "cost_pct": _pct_reduction(perf.get("estimated_cost_eur"), ca.get("estimated_cost_eur")),
            "host_emissions_pct": _pct_reduction(perf.get("host_emissions_gco2e"), ca.get("host_emissions_gco2e")),
        },
    }


def summarize(rows):
    known = sum(row["reference_count"] for row in rows)
    station_hours = [sh for row in rows if (sh := _station_hours(row)) is not None]
    total_sh = round(sum(station_hours), 6) if station_hours and len(station_hours) == len(rows) else None
    emissions = _sum_if_measured(rows, "host_emissions_gco2e")
    cost = _sum_if_measured(rows, "estimated_cost_eur")
    latencies = [(row.get("pipeline_latency_s") or {}).get("p95") for row in rows]
    clean_lat = [v for v in latencies if v is not None]
    return {
        "clips": sorted(row["clip"] for row in rows),
        "recall_pct": round(100 * sum(len(row["matches"]) for row in rows) / known, 1) if known else None,
        "energy_kwh": _sum_if_measured(rows, "host_energy_kwh"),
        "emissions_gco2e": emissions,
        "host_gco2e_per_station_hour": _ratio(emissions, total_sh),
        "estimated_cost_eur": cost,
        "cost_eur_per_station_hour": _ratio(cost, total_sh, digits=7),
        "station_hours": total_sh,
        "latency_p95_max_s": round(max(clean_lat), 2) if clean_lat else None,
    }


def build_carbon_report(events, backfill_periods, measurements, *, measured_host_kwh=None):
    earthquake_runs = [row for row in measurements if row["reference_count"] and row.get("study") != "backfill_recovery"]
    quiet_runs = [row for row in measurements if not row["reference_count"]]
    recovery_runs = [row for row in measurements if row.get("study") == "backfill_recovery"]
    totals = {key: summarize([row for row in earthquake_runs if row["mode"] == mode]) for key, mode in MODES.items()}
    actual, performance = totals["actual"], totals["always_performance"]
    comparable = bool(actual["clips"]) and actual["clips"] == performance["clips"]

    def difference(field):
        if comparable and actual[field] is not None and performance[field] is not None:
            return round(performance[field] - actual[field], 7)
        return None

    emissions = difference("emissions_gco2e")
    performance_emissions = performance["emissions_gco2e"]
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "observed_hours": round(sum(row["observation_s"] for row in earthquake_runs if row["mode"] == "carbon_aware") / 3600, 4),
        "measured_host_kwh": measured_host_kwh,
        "actual": actual,
        "baselines": {key: totals[key] for key in ("always_performance", "always_eco")},
        "savings_vs_always_performance": {
            "emissions_gco2e": emissions,
            "emissions_pct": round(100 * emissions / performance_emissions, 1) if emissions is not None and performance_emissions else None,
            "estimated_cost_eur": difference("estimated_cost_eur"),
        },
        "experiments": earthquake_runs,
        "earthquake_summary": [_normalize_run(row) for row in earthquake_runs],
        "quiet_experiments": quiet_runs,
        "quiet_summary": _summarize_quiet(quiet_runs),
        "recovery_experiments": recovery_runs,
        "station_counts": dict(CLIP_STATIONS),
        "events": {
            "total": len(events),
            "live": sum(event["source"] == "live" for event in events),
            "eco_live": sum(event["source"] == "live" and event["detected_by_profile"] == "eco" for event in events),
            "backfill_added": sum(event["source"] == "backfill" for event in events),
            "backfill_updated": sum(event["source"] == "live" and event["updated_by"] == "backfill" for event in events),
        },
        "backfill_periods": {
            "done": sum(period["status"] == "done" for period in backfill_periods),
            "pending": sum(period["status"] in ("pending", "scheduled", "running") for period in backfill_periods),
        },
    }


class ReplayMetrics:
    def collect(self):
        rows = {(row["mode"], row["clip"]): row for row in read_replay_results() if row["reference_count"]}
        for name, description, value in (
            ("recall", "Share of catalogue earthquakes detected", lambda row: row["recall"]),
            ("precision", "Share of detections matched in the catalogue", lambda row: row["precision"]),
            (
                "detection_delay_seconds", "Median origin-to-commit delay for matched live detections",
                lambda row: median_delay(row["live_timings"]),
            ),
            ("backfill_recovered", "Catalogue earthquakes recovered by backfill", lambda row: len(row["recovered"])),
        ):
            metric = GaugeMetricFamily(f"quakeshift_eval_{name}", description, labels=["profile", "clip"])
            for row in rows.values():
                sample = value(row)
                if sample is not None:
                    metric.add_metric([row["mode"], row["clip"]], sample)
            yield metric


def median_delay(timings):
    return median(timing["origin_to_commit_s"] for timing in timings) if timings else None
