# Receiver count and competing traffic

Use the scale runner for multi-receiver campaigns. For the sweep across 2, 4, 8 and 16 receivers, follow the scale cases in the SAGLU suite. Check achieved TCP traffic alongside the offered load.

| What to inspect | Files |
| --- | --- |
| Define the topology and coordinate receiver runs | [disco_16_receiver_profile.py](../../../disco_16_receiver_profile.py), [run_pico_scale.py](run_pico_scale.py), [pico_disco_worker.py](../../shared/pico_disco_worker.py) |
| Generate cross traffic and compare loaded paths | [cross_traffic.py](cross_traffic.py), [pico_cross_traffic.py](pico_cross_traffic.py), [pico_load_comparison.py](pico_load_comparison.py) |
| Measure receiver timing and verify the scale harness | [pico_scale_metrics.py](pico_scale_metrics.py), [pico_access_metrics.py](../../shared/pico_access_metrics.py), [test_pico_scale.py](../../../tests/test_pico_scale.py) |
| Find the receiver-count sweep and per-repeat scores | [saglu_matrix.py](../../comparisons/saglu/saglu_matrix.py), [repeats.csv](../../../evaluation/saglu-suite-20261126-021403/repeats.csv), [scale.png](../../../evaluation/saglu-suite-20261126-021403/scale.png) |
| Inspect raw scale and cross-traffic recordings | [pico-scale-20261123-112038-d52248](../../../results/pico-scale-20261123-112038-d52248), [pico-cross-20261123-195942-75e570](../../../results/pico-cross-20261123-195942-75e570) |

[Run tracker](../../RUNS.md) · [All experiments](../../README.md)
