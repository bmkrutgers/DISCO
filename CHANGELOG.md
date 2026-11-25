# DISCO experiment history

The first Git snapshot, `dceb7a0`, captures the source present after the weighted-recovery run. Earlier campaign records establish which features were enabled. Exact Git revisions are unavailable for those earlier runs.

| Campaign under `results/` | DISCO sender | Workload |
|---|---|---|
| `pico-cadence-20261124-062734-104632/all-conditions/changing-paths` | Two rounds per report, burst probing | 3 repeats of 5,000 updates |
| `live-20261125-013923-aea887c4` | Continuous two-round reports, grouped priority beacons and an additional beacon round matched to each application batch | 1 repeat of 1,000 updates |
| `live-20261125-020235-d5cd8b76` | Same beacon design, weighted recovery after a skipped update | 1 repeat of 1,000 updates |

All three changing-path campaigns used 16 receivers, 40 ms application intervals, five-second path changes and 100 Mbps configured cross traffic. The 1 ms comparison counts honest application callbacks for every offered update. A timing interval spanning 1 ms is inconclusive. The 5 ms / 30 ms and 5 ms / 40 ms summaries rescore the last campaign offline. Run `compare_sync_bounds.py` with the campaign directories to reproduce the 1 ms breakdown in `evaluation/`.

The Ubuntu queue worker, headless VM startup scripts, and kernel and sender sources are included in the snapshot. A live run needs the allocation's local `emulab-16.json`, SSH access and, for cross traffic, the workload inputs from the external simulator path in `cross_traffic.py`. Raw captures stay in the experiment workspace.

Future scale campaigns write `source-sha256.json` at launch. It records individual hashes for the project and deployed PICO Python, C, header and Makefile sources with LF line endings. The campaign metadata separately records the cross-traffic inputs. Historical runs retain their original metadata.
