"""Export CodeCarbon's host-wide energy estimate and host CPU time."""

import csv
import os
import time
from pathlib import Path
from tempfile import TemporaryDirectory

import psutil
from codecarbon import OfflineEmissionsTracker
from prometheus_client import Counter, start_http_server

ENERGY = Counter("quakeshift_host_energy_kwh", "CodeCarbon host CPU, GPU and RAM energy in kWh")
CPU = Counter("quakeshift_host_cpu_busy_seconds", "Busy CPU seconds for the entire host")


def busy_cpu_seconds():
    sample = psutil.cpu_times()._asdict()
    return sum(value for key, value in sample.items() if key not in ("idle", "iowait", "guest", "guest_nice"))


def main():
    with TemporaryDirectory() as directory:
        tracker = OfflineEmissionsTracker(
            country_iso_code="AUT", tracking_mode="machine", log_level="warning",
            output_dir=directory, on_csv_write="update", measure_power_secs=5,
        )
        output = Path(directory) / "emissions.csv"
        tracker.start()
        start_http_server(int(os.environ.get("HOST_ENERGY_PORT", "9105")))
        previous_energy, previous_cpu = 0.0, busy_cpu_seconds()
        try:
            while True:
                time.sleep(5)
                tracker.flush()
                with output.open(encoding="utf-8", newline="") as file:
                    energy = float(next(csv.DictReader(file))["energy_consumed"])
                cpu = busy_cpu_seconds()
                ENERGY.inc(max(0.0, energy - previous_energy))
                CPU.inc(max(0.0, cpu - previous_cpu))
                previous_energy, previous_cpu = energy, cpu
        finally:
            tracker.stop()


if __name__ == "__main__":
    main()
