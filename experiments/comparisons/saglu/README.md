# DISCO versus SAGLU application-ping emulation

The original suite scores two outcomes separately: player RTT balance and the gap between receiver socket reads. Its SAGLU arm samples UDP application ACKs, updates holds every five seconds and applies them with outbound Linux netem. The UDP ping table and Linux enforcement are substitutions. PICO, XDP and the DISCO qdisc belong to the DISCO arm.

| What to inspect | Files |
| --- | --- |
| Define static paths, inversion, return-only changes, waves, stress and scale | [saglu_matrix.py](saglu_matrix.py) |
| Set router paths and run matched repeats | [saglu_paths.py](saglu_paths.py), [saglu_suite.py](saglu_suite.py), [run_saglu.py](run_saglu.py) |
| Read the application-ping and hold implementation | [saglu_sender.py](saglu_sender.py) |
| Audit player RTTs, score receivers and plot results | [analyze_saglu.py](analyze_saglu.py), [plot_saglu_suite.py](plot_saglu_suite.py) |
| Inspect the 19-case suite, verified arms and scores | [test-matrix.csv](../../../evaluation/saglu-suite-20261126-021403/test-matrix.csv), [status.csv](../../../evaluation/saglu-suite-20261126-021403/status.csv), [summary.csv](../../../evaluation/saglu-suite-20261126-021403/summary.csv) |
| Read the report and identify follow-up control jobs | [report.md](../../../evaluation/saglu-suite-20261126-021403/report.md), [jobs.json](../../../evaluation/saglu-review-controls/jobs.json) |

The `half-*` jobs vary the RTT-to-hold rule. The `common-*` jobs change the return-path setup for stress tests. `cpu-16` compares DISCO with tracing enabled and disabled. `m1-*` defines a shared-plan sender replay control. Use the run tracker to see which cases have recorded output.

[Run tracker](../../RUNS.md) · [All experiments](../../README.md)
