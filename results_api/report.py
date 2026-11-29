"""Counterfactual carbon emissions, recall, and cloud compute cost comparison."""

from datetime import datetime, timezone

# Reference per-replica picker power (W) and vCPU shares aligned with k8s/pickers/pickers.yaml & ADR-003.
PROFILE_WATTS = {"eco": 1.5, "balanced": 4.0, "performance": 9.0}
PROFILE_VCPU = {"eco": 0.25, "balanced": 0.50, "performance": 0.75}
CLOUD_EUR_PER_VCPU_HOUR = 0.045  # Reference European container CPU rate (eu-central-1).
BACKFILL_CPU_DUTY_RATIO = 0.05   # Offline EQTransformer runs ~20x faster than 1x real time.
CLEAN_BACKFILL_GCO2_KWH = 110.0  # Fallback clean-window intensity when no clean switch row exists.


def _as_utc(value) -> datetime:
    dt = datetime.fromisoformat(value) if isinstance(value, str) else value
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def build_carbon_report(
    profile_changes: list[dict],
    events: list[dict],
    backfill_periods: list[dict],
    *,
    now: datetime | None = None,
    measured_host_kwh: float | None = None,
) -> dict:
    """Compare actual carbon-aware operation against always-performance and always-eco baselines."""
    now = _as_utc(now or datetime.now(timezone.utc))
    changes = sorted(profile_changes, key=lambda r: _as_utc(r["changed_at"]))
    totals = {k: {"energy_kwh": 0.0, "emissions_gco2e": 0.0, "estimated_cost_eur": 0.0} for k in ("actual", "always_performance", "always_eco")}

    def add_usage(bucket: str, profile: str, compute_hours: float, intensity: float) -> None:
        kwh = compute_hours * PROFILE_WATTS[profile] / 1000.0
        totals[bucket]["energy_kwh"] += kwh
        totals[bucket]["emissions_gco2e"] += kwh * intensity
        totals[bucket]["estimated_cost_eur"] += compute_hours * PROFILE_VCPU[profile] * CLOUD_EUR_PER_VCPU_HOUR

    total_hours = 0.0
    clean_intensities: list[float] = []
    for idx, row in enumerate(changes):
        start = _as_utc(row["changed_at"])
        end = _as_utc(changes[idx + 1]["changed_at"]) if idx + 1 < len(changes) else now
        hours = max(0.0, (end - start).total_seconds() / 3600.0)
        total_hours += hours
        replica_h = hours * max(1, int(row.get("replicas") or 1))
        intensity = float(row.get("carbon_intensity") or 0.0)
        if intensity < 150.0:
            clean_intensities.append(intensity)
        add_usage("actual", row["to_profile"], replica_h, intensity)
        add_usage("always_performance", "performance", replica_h, intensity)
        add_usage("always_eco", "eco", replica_h, intensity)

    backfill_intensity = min(clean_intensities) if clean_intensities else CLEAN_BACKFILL_GCO2_KWH
    backfill_done = [bp for bp in backfill_periods if bp.get("status") == "done"]
    backfill_pending = [bp for bp in backfill_periods if bp.get("status") in ("pending", "scheduled", "running")]
    for bp in backfill_done:
        span_h = max(0.0, (_as_utc(bp["period_end"]) - _as_utc(bp["period_start"])).total_seconds() / 3600.0)
        add_usage("actual", "performance", span_h * BACKFILL_CPU_DUTY_RATIO, backfill_intensity)

    total_events = len(events)
    live_events = sum(1 for e in events if e.get("source") == "live")
    backfill_added = sum(1 for e in events if e.get("source") == "backfill")
    backfill_updated = sum(1 for e in events if e.get("source") == "live" and e.get("updated_by") == "backfill")
    eco_events = sum(1 for e in events if e.get("detected_by_profile") == "eco")

    for bucket in totals.values():
        bucket["energy_kwh"] = round(bucket["energy_kwh"], 6)
        bucket["emissions_gco2e"] = round(bucket["emissions_gco2e"], 4)
        bucket["estimated_cost_eur"] = round(bucket["estimated_cost_eur"], 6)

    totals["actual"]["recall_pct"] = 100.0 if total_events > 0 else None
    totals["always_performance"]["recall_pct"] = 100.0 if total_events > 0 else None
    totals["always_eco"]["recall_pct"] = round((live_events / total_events) * 100.0, 1) if total_events > 0 else None

    perf_co2 = totals["always_performance"]["emissions_gco2e"]
    saved_co2 = round(perf_co2 - totals["actual"]["emissions_gco2e"], 4)
    return {
        "generated_at": now.replace(microsecond=0).isoformat().replace("+00:00", "Z"),
        "observed_hours": round(total_hours, 4),
        "measured_host_kwh": round(measured_host_kwh, 6) if measured_host_kwh is not None else None,
        "actual": totals["actual"],
        "baselines": {"always_performance": totals["always_performance"], "always_eco": totals["always_eco"]},
        "savings_vs_always_performance": {
            "emissions_gco2e": saved_co2,
            "emissions_pct": round((saved_co2 / perf_co2) * 100.0, 1) if perf_co2 > 0 else 0.0,
            "estimated_cost_eur": round(totals["always_performance"]["estimated_cost_eur"] - totals["actual"]["estimated_cost_eur"], 6),
        },
        "events": {"total": total_events, "live": live_events, "eco_live": eco_events, "backfill_added": backfill_added, "backfill_updated": backfill_updated},
        "backfill_periods": {"done": len(backfill_done), "pending": len(backfill_pending)},
        "methodology": {"profile_watts": PROFILE_WATTS, "profile_vcpu": PROFILE_VCPU, "cloud_eur_per_vcpu_hour": CLOUD_EUR_PER_VCPU_HOUR},
    }
