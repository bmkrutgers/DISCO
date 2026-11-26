# Path changes and recovery

After a path switch, track when the previous hold table is withdrawn and when consecutive updates first meet the sync and completion targets. The paired runs also measure the cost in probes and skipped offers.

| What to inspect | Files |
| --- | --- |
| Run an inversion or a series of path changes | [run_pico_disco.py](run_pico_disco.py), [pico_path_steps.py](pico_path_steps.py) |
| Choose a probe schedule or batch | [pico_scheduled_probes.py](pico_scheduled_probes.py), [pico_adaptive_probes.py](pico_adaptive_probes.py), [pico_batch_beacons.py](pico_batch_beacons.py) |
| Predict a switch and measure recovery | [pico_change_predictor.py](pico_change_predictor.py), [pico_recovery.py](pico_recovery.py), [pico_step_metrics.py](pico_step_metrics.py) |
| Check recovery and probe behavior | [test_pico_disco.py](../../../tests/test_pico_disco.py), [test_pico_steps.py](../../../tests/test_pico_steps.py), [test_pico_change_predictor.py](../../../tests/test_pico_change_predictor.py), [test_scheduled_probes.py](../../../tests/test_scheduled_probes.py), [test_adaptive_probes.py](../../../tests/test_adaptive_probes.py), [test_batch_beacons.py](../../../tests/test_batch_beacons.py) |
| Score matched traces and equal probe budgets | [analyze_paired_recovery.py](analyze_paired_recovery.py), [compare_equal_budget_delays.py](compare_equal_budget_delays.py), [analyze_app_intervals.py](analyze_app_intervals.py) |
| Read per-switch and aggregate scores | [paired-recovery-changes.csv](../../../evaluation/paired-recovery-changes.csv), [paired-recovery-summary.csv](../../../evaluation/paired-recovery-summary.csv), [equal-budget-summary.csv](../../../evaluation/equal-budget-summary.csv) |
| Compare burst sizes, round counts and application intervals | [burst-size-access.csv](../../../evaluation/burst-size-access.csv), [burst-rounds-performance.csv](../../../evaluation/burst-rounds-performance.csv), [design-and-update-intervals.md](../../../evaluation/design-and-update-intervals.md) |

[Run tracker](../../RUNS.md) · [All experiments](../../README.md)
