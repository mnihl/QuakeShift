"""Pure decision rules for profile switching, hysteresis, lag scaling, and backfill timing."""

from dataclasses import dataclass
from datetime import datetime, timedelta

PROFILES = ("eco", "balanced", "performance")
STEP_DOWN = {"performance": "balanced", "balanced": "eco"}


@dataclass
class Thresholds:
    low_max_gco2_kwh: float = 150.0
    high_min_gco2_kwh: float = 300.0
    cooldown_seconds: int = 180
    hysteresis_gco2_kwh: float = 15.0
    lag_scale_up: int = 12
    lag_scale_down: int = 2
    max_replicas: int = 3


@dataclass
class OverrideState:
    profile: str
    expires_at: datetime
    reason: str


@dataclass
class Decision:
    profile: str
    replicas: int
    reason: str


def desired_profile_with_hysteresis(current_profile: str, intensity: float, t: Thresholds) -> str:
    """Map carbon intensity to eco/balanced/performance with a deadband around band edges."""
    h = t.hysteresis_gco2_kwh
    lo = t.low_max_gco2_kwh + (h if current_profile == "performance" else -h)
    hi = t.high_min_gco2_kwh + (-h if current_profile == "eco" else h)
    if intensity < lo or (current_profile != "performance" and intensity == lo):
        return "performance"
    if intensity > hi or (current_profile != "eco" and intensity == hi):
        return "eco"
    return "balanced"


def choose_profile_and_replicas(
    current_profile: str,
    current_replicas: int,
    intensity: float,
    lag: int,
    *,
    thresholds: Thresholds,
    now: datetime,
    last_switch_at: datetime | None = None,
    override: OverrideState | None = None,
    aftershock_active: bool = False,
    sustained_high_lag: bool = False,
) -> Decision:
    """Compute target picker profile and replica count for one controller tick."""
    replicas = max(1, current_replicas)

    if override is not None and now < override.expires_at:
        return Decision(override.profile, replicas, f"override:{override.reason}")
    if aftershock_active:
        return Decision("performance", replicas, "aftershock_boost")

    # SLO lag guard: scale active deployment 1 -> N first; step down only if max replicas can't clear lag.
    if lag >= thresholds.lag_scale_up:
        if replicas < thresholds.max_replicas:
            return Decision(current_profile, replicas + 1, "lag_scale_up")
        if sustained_high_lag and current_profile in STEP_DOWN:
            return Decision(STEP_DOWN[current_profile], replicas, "lag_step_down")
        return Decision(current_profile, replicas, "lag_at_max_replicas")

    target_replicas = replicas - 1 if (lag <= thresholds.lag_scale_down and replicas > 1) else replicas
    desired = desired_profile_with_hysteresis(current_profile, intensity, thresholds)

    if desired != current_profile:
        if last_switch_at is not None and (now - last_switch_at).total_seconds() < thresholds.cooldown_seconds:
            return Decision(current_profile, target_replicas, "cooldown_active")
        return Decision(desired, target_replicas, f"carbon_band:{desired}")

    return Decision(current_profile, target_replicas, "lag_scale_down" if target_replicas < replicas else "steady")


def choose_backfill_schedule(
    forecast_points: list[dict],
    retention_deadline: datetime,
    *,
    low_max_gco2_kwh: float,
    now: datetime,
) -> datetime | None:
    """Pick the cleanest upcoming forecast timestamp before Kafka retention expires."""
    if now >= retention_deadline:
        return None
    if retention_deadline - now <= timedelta(hours=12):
        return now

    safety_cutoff = retention_deadline - timedelta(hours=1)
    candidates = [
        (float(p["intensity_gco2_kwh"]), ts)
        for p in forecast_points
        if now <= (ts := datetime.fromisoformat(p["timestamp"])) <= safety_cutoff
    ]
    if not candidates:
        return None
    best_intensity, best_ts = min(candidates)
    if best_intensity <= low_max_gco2_kwh or retention_deadline - now <= timedelta(hours=24):
        return best_ts
    return None
