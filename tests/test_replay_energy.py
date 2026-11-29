from scripts import compare_replays as replay


def test_picker_emissions_use_each_phases_grid_intensity(monkeypatch):
    def increase(metric, seconds, finish):
        if metric == replay.PICKER_CPU:
            return {420: 10, 180: 20, 600: 30}[seconds]
        if metric == replay.CLUSTER_CPU:
            return 40
        if metric == "quakeshift_host_cpu_busy_seconds_total":
            return 200 if seconds == 600 else 100
        return 2 if finish == 420 else 1

    monkeypatch.setattr(replay, "increase", increase)
    result = replay.energy_metrics(0, 600, 420, 180)
    assert result["picker_emissions_by_phase_gco2e"] == {"dirty": 72.0, "clean": 22.0}
    assert result["estimated_picker_emissions_gco2e"] == 94
    assert result["estimated_picker_energy_kwh"] == 0.4
