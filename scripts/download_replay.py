"""Download a pinned replay with GEOFON's EIDA routing service.

Run with python scripts/download_replay.py for Umbertide, or add tyrol
for the Austrian replay. The output goes to data/raw/.

Umbertide waveforms: INGV Rete Sismica Nazionale, DOI 10.13127/SD/X0FXNH7QFY.
Tyrol waveforms: GeoSphere Austria, Austrian Seismic Network, DOI 10.7914/SN/OE.
Event references: data/replay/emsc_reference.csv, from the EMSC-RTS catalogue.

The archive can include samples outside the requested interval. Trim to
the selected clip's start and end times (UTC) when preparing replay windows.
"""

import argparse
import time
from pathlib import Path
from urllib.parse import urlencode
from urllib.error import URLError
from urllib.request import Request, urlopen

ROUTING_URL = "https://geofon.gfz.de/eidaws/routing/1/query"
ITALY_STATIONS = ("ATVO", "ATMI", "ATFO", "ATPC", "MURB", "APEC")
TYROL_STATIONS = ("SQTA", "MOTA", "WATA", "WTTA", "FETA", "RETA", "DAVA", "ABTA", "LESA")
QUIET_REPLAY = "tyrol_quiet"
SMALL_REPLAY = "tyrol_small"
EDGE_REPLAY = "visso"
RECOVERY_REPLAYS = (SMALL_REPLAY, "pillersee_25", "cagli")
CLIPS = {
    "umbertide": {
        "network": "IV",
        "stations": ITALY_STATIONS,
        "start_time": "2023-03-09T19:07:06",
        "end_time": "2023-03-09T19:10:06",
        "filename": "umbertide_20230309.mseed",
    },
    "tyrol": {
        "network": "OE",
        "stations": TYROL_STATIONS,
        "start_time": "2024-10-31T19:18:42",
        "end_time": "2024-10-31T19:21:42",
        "filename": "tyrol_20241031.mseed",
    },
    QUIET_REPLAY: {
        "network": "OE",
        "stations": TYROL_STATIONS,
        "start_time": "2024-10-30T02:20:00",
        "end_time": "2024-10-30T02:29:30",
        "filename": "tyrol_quiet_20241030.mseed",
    },
    SMALL_REPLAY: {
        "network": "OE",
        "stations": TYROL_STATIONS,
        "start_time": "2024-10-16T01:14:44",
        "end_time": "2024-10-16T01:17:44",
        "filename": "tyrol_small_20241016.mseed",
    },
    "pillersee_25": {
        "network": "OE",
        "stations": TYROL_STATIONS,
        "start_time": "2024-01-25T00:23:00",
        "end_time": "2024-01-25T00:26:00",
        "filename": "pillersee_20240125.mseed",
    },
    "cagli": {
        "network": "IV",
        "stations": ITALY_STATIONS,
        "start_time": "2024-04-10T13:32:50",
        "end_time": "2024-04-10T13:35:50",
        "filename": "cagli_20240410.mseed",
    },
    EDGE_REPLAY: {
        "network": "IV",
        "stations": ITALY_STATIONS,
        "start_time": "2023-05-11T23:40:58",
        "end_time": "2023-05-11T23:43:58",
        "filename": "visso_20230511.mseed",
    },
}


def fetch(request, timeout):
    """Read a response, retrying because the EIDA services sometimes time out."""
    for attempt in range(1, 5):
        try:
            with urlopen(request, timeout=timeout) as response:
                return response.read(), response.headers.get_content_type()
        except (URLError, TimeoutError) as error:
            if attempt == 4:
                raise
            print(f"Attempt {attempt} failed ({error}); retrying in {10 * attempt} s")
            time.sleep(10 * attempt)


def main():
    parser = argparse.ArgumentParser(description="Download a QuakeShift replay.")
    parser.add_argument("clip", choices=CLIPS, nargs="?", default="umbertide")
    clip = CLIPS[parser.parse_args().clip]

    query = urlencode(
        {
            "service": "dataselect",
            "format": "post",
            "network": clip["network"],
            "station": ",".join(clip["stations"]),
            "location": "--",
            "channel": "HH?",
            "starttime": clip["start_time"],
            "endtime": clip["end_time"],
        }
    )
    route = fetch(f"{ROUTING_URL}?{query}", 30)[0].decode("ascii").strip()

    endpoint, _, selection = route.partition("\n")
    if not selection or "\n\n" in selection:
        raise SystemExit("Expected one EIDA archive for the pinned stations.")

    request = Request(
        endpoint,
        data=(selection + "\n").encode("ascii"),
        headers={"Content-Type": "text/plain"},
    )
    waveforms, content_type = fetch(request, 60)
    if not waveforms or content_type != "application/vnd.fdsn.mseed":
        raise SystemExit("The EIDA archive did not return MiniSEED waveforms.")

    output = Path(__file__).resolve().parents[1] / "data/raw" / clip["filename"]
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_bytes(waveforms)
    print(f"Saved {len(waveforms):,} bytes to {output}")


if __name__ == "__main__":
    main()
