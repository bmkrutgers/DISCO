# DISCO versus CloudEx-style receiver release

The comparison measures when an application can access each update and how long the slowest receiver takes. Inspect the configured receiver-release policy and starting headroom in the campaign record before interpreting a score.

| What to inspect | Files |
| --- | --- |
| Find arm settings and the receiver-release implementation | [run_pico_scale.py](../../mechanisms/scale/run_pico_scale.py), [pico_disco_worker.py](../../shared/pico_disco_worker.py) |
| Run and validate the two-probe comparison | [run_two_probe_suite.py](run_two_probe_suite.py) |
| Score application access and deadline success | [score_two_probe.py](score_two_probe.py), [pico_access_metrics.py](../../shared/pico_access_metrics.py), [analyze_cloudex_stress.py](analyze_cloudex_stress.py) |
| Read the stress campaign configuration and results | [cloudex-stress-control-campaign.json](../../../evaluation/cloudex-stress-control-campaign.json), [cloudex-stress-paired-campaign.json](../../../evaluation/cloudex-stress-paired-campaign.json), [cloudex-stress-summary.csv](../../../evaluation/cloudex-stress-summary.csv) |
| Inspect two-probe evidence | [two-probe-sync.csv](../../../evaluation/two-probe-sync.csv), [two-probe-15-25ms](../../../results/two-probe-15-25ms) |

[Run tracker](../../RUNS.md) · [All experiments](../../README.md)
