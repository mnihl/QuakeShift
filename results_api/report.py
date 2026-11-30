"""Publish measured replay comparisons and current event counts."""

import json
from datetime import datetime, timezone
from pathlib import Path
from statistics import median

from prometheus_client.core import GaugeMetricFamily

RESULTS_PATH = Path(__file__).with_name("replay_results.json")
MODES = {"actual": "carbon_aware", "always_performance": "always_performance", "always_eco": "always_eco"}


def read_replay_results():
    return json.loads(RESULTS_PATH.read_text(encoding="utf-8"))


def _sum_if_measured(rows, field):
    values = [row[field] for row in rows]
    return round(sum(values), 7) if values and None not in values else None


def summarize(rows):
    known = sum(row["reference_count"] for row in rows)
    return {
        "clips": sorted(row["clip"] for row in rows),
        "recall_pct": round(100 * sum(len(row["matches"]) for row in rows) / known, 1) if known else None,
        "energy_kwh": _sum_if_measured(rows, "host_energy_kwh"),
        "emissions_gco2e": _sum_if_measured(rows, "host_emissions_gco2e"),
        "estimated_cost_eur": _sum_if_measured(rows, "estimated_cost_eur"),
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
        "quiet_experiments": quiet_runs,
        "recovery_experiments": recovery_runs,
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
