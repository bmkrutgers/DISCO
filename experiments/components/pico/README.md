# PICO measurement and receiver XDP

Read the deployed implementation in capture order. The XDP stub timestamps ingress, the controller bounds forward delay, and the hold calculation compares receivers.

| What to inspect | Files |
| --- | --- |
| Capture and reply at receiver ingress | [ingress.c](../../../pico-xdp-emulab/pico-beacon-stub/ingress.c), [beacon.h](../../../pico-xdp-emulab/pico-beacon-stub/beacon.h), [stub.py](../../../pico-xdp-emulab/pico-beacon-stub/stub.py) |
| Install the standalone PICO source bundle | [install_pico_xdp.py](../../../install_pico_xdp.py) |
| Collect bursts and publish estimates | [service.py](../../../pico-xdp-emulab/pico-beacon-stub/service.py), [pico.py](../../../pico-xdp-emulab/pico-standalone/pico.py), [disco_holds.py](../../../pico-xdp-emulab/pico-standalone/disco_holds.py) |
| Run live beacons and reference changes | [run_pico.py](../../../pico-xdp-emulab/pico-beacon-stub/run_pico.py), [run_pico_reference.py](run_pico_reference.py) |
| Audit clocks and replay sink claims | [clock_audit.py](../../../pico-clock-audit/clock_audit.py), [audit_claims.py](../../../pico-xdp-emulab/pico-beacon-stub/audit_claims.py), [replay_sink_access.py](replay_sink_access.py) |
| Test timestamp bounds, inversion and service behavior | [test_stub.py](../../../pico-xdp-emulab/pico-beacon-stub/test_stub.py), [test_inversion.py](../../../pico-xdp-emulab/pico-beacon-stub/test_inversion.py), [test_service.py](../../../pico-xdp-emulab/pico-beacon-stub/test_service.py) |
| Inspect a recorded reference run | [pico-reference-20261123-072922-e50622f6](../../../results/pico-reference-20261123-072922-e50622f6) |

[Run tracker](../../RUNS.md) · [All experiments](../../README.md)
