# DISCO sender and Linux qdisc

Follow one group update from the sender into the qdisc. The reference copy's first dequeue anchors the spacing for the remaining receivers.

| What to inspect | Files |
| --- | --- |
| Group, tag and submit copies | [disco_udp.py](disco_udp.py), [disco_batch.py](disco_batch.py), [disco_sendmmsg.py](disco_sendmmsg.py), [run_sender.py](run_sender.py) |
| Enforce holds at dequeue and prioritize probes | [sch_disco.c](kernel/sch_disco.c), [disco_calendar.h](kernel/disco_calendar.h), [disco_beacons.h](kernel/disco_beacons.h) |
| Build and install the scheduler | [Makefile](kernel/Makefile), [setup_qdisc.py](setup_qdisc.py) |
| Run a local FQ/DISCO comparison and inspect dequeue timing | [run_local.py](run_local.py), [run_cdf_campaign.py](run_cdf_campaign.py), [diagnose_watchdog.py](diagnose_watchdog.py) |
| Check batching and timing metrics | [test_disco_sendmmsg.py](../../../tests/test_disco_sendmmsg.py), [test_metrics.py](../../../tests/test_metrics.py), [mode2_metrics.py](mode2_metrics.py) |
| Inspect recorded local runs and pooled distributions | [local-cdf-controls-01](../../../local-cdf-controls-01), [local-cdf-01](../../../local-cdf-01), [plot_pooled_cdfs.py](plot_pooled_cdfs.py) |

[Run tracker](../../RUNS.md) · [All experiments](../../README.md)
