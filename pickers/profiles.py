"""Seismic wave pickers for eco, balanced, and performance profiles."""

import os

import numpy as np
from obspy import Stream, Trace, UTCDateTime
from obspy.signal.trigger import classic_sta_lta

MODELS = {
    "PhaseNet": "phasenet-instance-v2",
    "EQTransformer": "eqtransformer-instance-v2",
}
DEFAULT_STA_LTA_THRESHOLD = 5.0
DEFAULT_CORE_STATIONS = ("IV.ATVO", "IV.ATMI", "IV.ATFO")


def format_utc_ms(value):
    """Format a UTC timestamp as ISO-8601 milliseconds with trailing Z."""
    return (UTCDateTime(value) + 0.0005).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def build_stream(window):
    """Convert one CONTRACTS.md waveform window into a 3-channel ObsPy Stream."""
    network, station = window["station"].split(".", 1)
    start = UTCDateTime(window["window_start"])
    rate = float(window["sample_rate_hz"])
    traces = [
        Trace(
            data=np.asarray(window["channels"][axis], dtype=np.float64),
            header={
                "network": network,
                "station": station,
                "location": "",
                "channel": f"HH{axis}",
                "sampling_rate": rate,
                "starttime": start,
            },
        )
        for axis in "ZNE"
    ]
    if len({len(tr.data) for tr in traces}) != 1 or len(traces[0].data) == 0:
        raise ValueError(f"Window {window['window_id']} needs non-empty equal-length Z/N/E channels")
    return Stream(traces)


class SeisBenchPicker:
    """Runs a pretrained SeisBench INSTANCE v2 model (PhaseNet or EQTransformer) on CPU."""

    def __init__(self, model_name, profile, *, source="live", model=None):
        self.profile = profile
        self.source = source
        self.model_version = MODELS[model_name]
        if model is None:
            import seisbench.models as sbm

            model = getattr(sbm, model_name).from_pretrained("instance", version_str="2")
            model.to("cpu")
            model.eval()
        self.model = model

    def pick_window(self, window, *, source=None, picked_at=None):
        """Identify P and S arrivals in one waveform window in CONTRACTS.md `picks` format."""
        output = self.model.classify(build_stream(window))
        picked_iso = format_utc_ms(picked_at or UTCDateTime())
        ingested_iso = window.get("ingested_at") or picked_iso
        start, end = UTCDateTime(window["window_start"]), UTCDateTime(window["window_end"])
        station = window["station"]
        active_source = source or self.source

        picks = []
        for raw in output.picks:
            phase = str(raw.phase).upper()
            peak = UTCDateTime(raw.peak_time)
            if phase not in ("P", "S") or not (start <= peak < end):
                continue
            pick_time = format_utc_ms(peak)
            picks.append({
                "pick_id": f"{station}:{phase}:{pick_time}:{self.profile}",
                "window_id": window["window_id"],
                "station": station,
                "phase": phase,
                "pick_time": pick_time,
                "probability": round(float(raw.peak_value), 4),
                "profile": self.profile,
                "model_version": self.model_version,
                "source": active_source,
                "ingested_at": ingested_iso,
                "picked_at": picked_iso,
            })
        return sorted(picks, key=lambda p: (p["pick_time"], p["phase"]))


class EcoPicker:
    """Gates core-station windows with ObsPy classic STA/LTA (1 s / 30 s) before PhaseNet."""

    def __init__(self, core_stations=None, *, threshold=DEFAULT_STA_LTA_THRESHOLD, source="live", phasenet=None):
        self.profile = "eco"
        self.source = source
        items = DEFAULT_CORE_STATIONS if core_stations is None else (
            core_stations.split(",") if isinstance(core_stations, str) else core_stations
        )
        self.core_stations = frozenset(s.strip() for s in items if s.strip())
        self.threshold = float(threshold)
        self.phasenet = phasenet or SeisBenchPicker("PhaseNet", "eco", source=source)
        self.model_version = self.phasenet.model_version

    def should_run_model(self, window):
        if self.core_stations and window["station"] not in self.core_stations:
            return False
        z = np.asarray(window["channels"]["Z"], dtype=np.float64)
        rate = float(window["sample_rate_hz"])
        nsta, nlta = max(1, int(round(rate))), max(2, int(round(30.0 * rate)))
        if z.size == 0:
            return False
        if z.size <= nlta:
            return True
        cft = classic_sta_lta(z - float(np.mean(z)), nsta, nlta)
        return float(np.max(cft)) >= self.threshold

    def pick_window(self, window, *, source=None, picked_at=None):
        if not self.should_run_model(window):
            return []
        return self.phasenet.pick_window(window, source=source or self.source, picked_at=picked_at)


def create_picker(profile, *, source="live", core_stations=None, sta_lta_threshold=None):
    """Build the picker matching `profile` (`eco`, `balanced`, or `performance`)."""
    name = profile.strip().lower()
    if name == "eco":
        raw_core = core_stations if core_stations is not None else os.environ.get("CORE_STATIONS")
        thresh = sta_lta_threshold if sta_lta_threshold is not None else float(
            os.environ.get("STA_LTA_THRESHOLD", DEFAULT_STA_LTA_THRESHOLD)
        )
        return EcoPicker(core_stations=raw_core, threshold=thresh, source=source)
    if name == "balanced":
        return SeisBenchPicker("PhaseNet", "balanced", source=source)
    if name == "performance":
        return SeisBenchPicker("EQTransformer", "performance", source=source)
    raise ValueError(f"Unknown PICKER_PROFILE {profile!r}; expected eco, balanced, or performance")
