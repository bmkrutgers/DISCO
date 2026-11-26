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

## Scheduled priority probes

Source snapshot `82c3494` adds two 28-byte priority probes per sink for each future application update. The sender advances each sink's probes using its previous round-trip measurements. The XDP reply has the same length. The first integration attempt, `live-20261125-050353-a3af0b5d`, had a wire-format mismatch and zero measured scheduled replies. It is excluded.

In the corrected campaign, `live-20261125-050721-613a9f20`, all 32,000 scheduled probes were verified at qdisc dequeue and received XDP replies. All 1,000 updates had both replies from all sinks before the intended tick. The target table was ready at the tick in 717 updates, ready at actual batch creation in 882, and used as the measured plan for 879 sends. DISCO skipped seven isolated updates and delivered the other 993 to all 16 sinks. See `evaluation/scheduled-access.csv` and `evaluation/scheduled-probe-timing.json`. The 30 and 40 ms deadlines are scores from the same run. The original configured completion budget was 15 ms.

## Request size with two unscheduled priority rounds

Campaign `live-20261125-053524-13e64d86` compared 20-byte and 28-byte UDP request payloads using source snapshot `6269221`. Both arms used 28-byte replies, the original two-round burst, grouped priority, and the same application scheduler. Per-update probes and weighted recovery were disabled. Each arm used 16 sinks, a 40 ms application interval, 1,000 warmup offers, 1,000 scored offers, and seven path changes spaced five seconds apart. The request-size order was reversed in repeat 2. The TCP workload used a common seed within each repeat. Achieved traffic was about 328 Mbps in repeat 1 and 42 Mbps in repeat 2.

| Request payload | Confirmed 1 ms sync, repeats 1 / 2 | Confirmed 5 ms sync and 40 ms deadline, repeats 1 / 2 | Skips, repeats 1 / 2 | Longest skip streak, repeats 1 / 2 |
|---|---|---|---|---|
| 20 bytes | 87.5% / 94.4% | 96.8% / 96.4% | 14 / 15 | 2 / 3 |
| 28 bytes | 84.3% / 94.6% | 95.9% / 95.9% | 16 / 14 | 3 / 2 |

All percentages use honest callbacks across all offered updates. Both sizes had 1,970 of 2,000 offers confirmed within the 40 ms deadline. One delivered compact-arm update lacked a timing bound. All 25,760 compact requests and all 25,856 standard requests received replies across the full probe captures. Every reported round passed the complete-group dequeue check. The compact format saves 8 bytes per request and 256 bytes per two-round report across 16 sinks. See `evaluation/burst-size-access.csv` and `evaluation/burst-size-verification.csv`.

## Two, three and four compact priority rounds

Campaign `live-20261125-063043-693af9d2` used 20-byte UDP requests and 28-byte replies. Every burst sent one probe per sink in each round, with rounds spaced 10 ms apart. Every arm used 16 sinks, a 40 ms update interval and seven path changes five seconds apart. Each count had two fresh repeats of 1,000 scored offers each. TCP traffic seeds and run orders were 42 (2, 3, 4) and 43 (3, 4, 2). Scheduled per-update probes and weighted recovery were disabled.

| Probes per sink per burst | 1 ms sync | 5 ms sync and 40 ms deadline | 40 ms deadline | Skipped offers | Longest skip streak |
|---|---|---|---|---|---|
| 2 | 90.55% | 96.05% | 98.55% | 26 | 3 |
| 3 | 88.90% | 95.70% | 98.10% | 37 | 3 |
| 4 | 88.95% | 95.85% | 98.00% | 39 | 3 |

Percentages count all offered updates and use the upper timing bound at the receiver application callback. Per-repeat values, achieved traffic, probe rates, replies and report intervals are in `evaluation/burst-rounds-performance.csv`.

## Application interval and design diagnosis

Campaign `live-20261125-065526-1e65c36c` completed two repeats each at 20, 40 and 80 ms using compact priority bursts. The joint 5 ms sync and 40 ms deadline scores were 96.05%, 95.85% and 96.30%. All 157 offers sent with the previous slowest sink after a confirmed switch missed the joint target. See `evaluation/design-and-update-intervals.md` for the historical design comparison and the interval test.

## Irregular application offers

Campaign `live-20261125-075234-61d6c8d0` contains 16 completed arms. Four completed arms from `live-20261125-073446-adc4621c` were retained after a cadence calculation rejected two out-of-order scheduled probe sequences in the next arm. The corrected calculation uses the actual socket submission times for scheduled probes. The interrupted arm was repeated. Both designs used a 20-byte request and a 28-byte XDP reply, two traffic seeds, two application traces per random rate, a 40-second warmup and a 40-second measurement window. Each run had seven path changes. The second repeat reversed the arm order.

The application perturbed interior offers independently by up to 45% of the nominal period. The fixed control used a 40 ms interval. Planned offer offsets were matched exactly between paired runs. The scheduler used the nominal rate, phase start and observations of previous offers. The probe sequence and sink slot join compact XDP replies and sender dequeues to the intended application update.

Recovery is measured from a path change to the last receiver callback of the first of three successive offers meeting 5 ms sync and a 40 ms deadline. The reported median uses the conservative upper time bound for every switch. A skipped or unbounded offer breaks the streak.

| Trace | Mean interval | Design | Joint pass | Median recovery | Delivered after a skip | Joint pass after a skip | Probe requests/s/sink |
|---|---|---|---|---|---|---|---|
| fixed | 40 ms | scheduled | 98.0% | 141.97 ms | 14/14 | 10/14 | 50.01 |
| fixed | 40 ms | burst | 96.15% | 253.23 ms | 14/28 | 14/28 | 10.05 |
| jitter | 20 ms | scheduled | 98.675% | 99.3 ms | 14/14 | 10/14 | 99.98 |
| jitter | 20 ms | burst | 95.925% | 236.15 ms | 14/62 | 14/62 | 9.77 |
| jitter | 40 ms | scheduled | 98.15% | 132.2 ms | 14/14 | 12/14 | 50.01 |
| jitter | 40 ms | burst | 96.05% | 275.96 ms | 14/30 | 14/30 | 9.88 |
| jitter | 80 ms | scheduled | 97.9% | 178.27 ms | 5/5 | 4/5 | 25.01 |
| jitter | 80 ms | burst | 96.1% | 269.85 ms | 14/18 | 14/18 | 9.75 |

The designs differ in probe schedule, probe traffic and use of weighted recovery. The random release process models jitter around a nominal rate. Long idle periods and event-driven bursts are outside this experiment. The per-arm and per-switch measurements are in `evaluation/paired-recovery-*.csv`.

## Equal probe budget on irregular 40 ms updates

Campaign `live-20261125-085815-4a2ff15b` ran on 16 sinks. Each setting used two 20-byte UDP requests per sink per target update, a 10 ms pair gap and 28-byte XDP replies. The two repeats used different application and TCP seeds. All four variants in a repeat shared the same planned application offsets and TCP seed. The order was A, B, C, D in the first repeat and D, C, B, A in the second. Sink-1 alternated between 0 and 20 ms of added delay every five seconds. Each arm had 1,000 scored offers after warmup. About 50 probe requests/s/sink were sent. The common-time control used the same update-linked probe calendar as the per-path arms. The earlier independent burst baseline sent about 10 requests/s/sink.

| Probe timing | Weighted recovery | Joint passes / offered | Median recovery upper bound | Delivered after a skip | Met both targets after a skip |
|---|---|---|---|---|---|
| A common | off | 1959/2000 | 165.4 ms | 13/22 | 13/22 |
| B common | on | 1965/2000 | 133.5 ms | 14/14 | 12/14 |
| C per-path | off | 1962/2000 | 144.8 ms | 13/20 | 13/20 |
| D per-path | on | 1966/2000 | 129.3 ms | 13/13 | 11/13 |

The joint target was a confirmed callback gap of at most 5 ms and a last callback within 40 ms of creation. Recovery time uses the last callback of the first of three consecutive updates that met both targets after a switch. Across all arms, 131 of 148 joint misses occurred on updates created in the first 500 ms after a change. See `evaluation/equal-budget-*.csv` for the matched switch comparisons, each repeat and the individual path changes. The campaign settings and launch source hashes are also under `evaluation/`.

## Higher forward path delays on the same irregular application traces

Campaign `live-20261125-100504-145ccd26` raised the fixed sink-16 delay to 25 ms and stepped sink-1 between 0 and 35 ms every five seconds. The other 14 paths kept their original settings. Each repeat used the same application and TCP seeds as `live-20261125-085815-4a2ff15b`. The forward-path measurements and callback scores are in `evaluation/delay-spread-phases.csv` and `evaluation/delay-spread-comparison.csv`. The joint target was a confirmed 5 ms callback gap and a 40 ms application deadline. Recovery uses the upper completion bound for the first of three successive joint passes.

| Design | Original joint pass rate | Wider joint pass rate | Wider median recovery | Wider next update delivered after a skip |
|---|---|---|---|---|
| A | 97.95% | 86.10% | 194.1 ms | 13/24 |
| B | 98.25% | 83.50% | 171.1 ms | 12/12 |
| C | 98.10% | 85.60% | 197.4 ms | 12/19 |
| D | 98.30% | 85.95% | 156.8 ms | 12/12 |

## Early publication, per-update table selection and bounded weighted recovery

Campaign `live-20261125-120101-d2dca7a4` repeated `live-20261125-100504-145ccd26` with the same 25/35 ms path spread, app and TCP seeds, priority probe count and two repeats. Scheduled probe reports now publish after the closing clock checks and are indexed by coflow and update. Weighted predictions keep their source expiry; a recovery send without usable evidence explicitly selects zero holds. The full comparison and version checks are in `evaluation/target-table-comparison.csv` and `evaluation/target-table-verification.csv`.

| Design | Matching tables before / after (2,000 offers each) | Joint target before / after | After-skip deliveries after change |
|---|---|---|---|
| A | 804 / 1089 | 86.10% / 84.25% | 11/15 |
| B | 823 / 1070 | 83.50% / 83.90% | 8/8 |
| C | 1104 / 1662 | 85.60% / 83.55% | 11/15 |
| D | 1080 / 1666 | 85.95% / 85.35% | 11/11 |

## Withdrawal recovery and batched Linux sends

Campaign `live-20261125-134441-251abfda` used the same app and TCP seeds, path changes, two repeats and probe budget as `live-20261125-120101-d2dca7a4`. All four revised arms used sendmmsg. B and D also checked both withdrawal rounds for a provisional hold plan. The joint score counts all offered updates that met both 5 ms sync and the 40 ms deadline. The manifest records the origin and trigger sequences of each provisional decision. See `evaluation/batch-fix-comparison.csv`, `batch-fix-recovery.csv` and `batch-fix-sender.csv`.

| Design | Previous joint pass | Revised joint pass | Next delivered / opportunities | Provisional joint / sent |
|---|---|---|---|---|
| A | 84.25% | 98.20% | 8/9 | 0/0 |
| B | 83.90% | 98.70% | 0/0 | 14/14 |
| C | 83.55% | 97.85% | 9/13 | 0/0 |
| D | 85.35% | 98.50% | 1/1 | 16/16 |

## Design D and CloudEx-style adaptive receiver release under stress

Campaign `live-20261125-142051-ac0b6d57` compared D with the local two-probe runner’s 12 ms initial receiver release delay. Each setting ran three repeats with 1,000 warmup offers and 2,000 measured offers per repeat across 16 sinks. Sink-16 had 25 ms added delay. Sink-1 switched between 0 and 35 ms every five seconds. Application intervals varied around 40 ms. The scorer verified identical planned application schedules, path settings and TCP workload seeds within each repeat. All six runs used batched application sends. The per-message receiver release delay adapted from late-arrival feedback after startup.

| Design | Confirmed 1 ms sync | Confirmed 5 ms sync | Confirmed 40 ms deadline | Confirmed 5 ms sync and 40 ms deadline |
|---|---:|---:|---:|---:|
| D | 5,480/6,000 | 5,910/6,000 | 5,938/6,000 | 5,906/6,000 |
| CloudEx-style, 12 ms start | 0/6,000 | 276/6,000 | 5,998/6,000 | 276/6,000 |

The original evaluation target was 5 ms between the first and last sink callbacks and 40 ms from update creation to the last callback. We also rescored the same captures at 2 ms. D met the 2 ms sync threshold on 5,879 of 6,000 offers (97.98%) and met both the 2 ms threshold and the 40 ms deadline on 5,876 (97.93%). The CloudEx-style baseline had zero confirmed 2 ms passes with the project's fixed 12 ms start. Tightening the sync threshold reduced D's joint score by 30 offers (0.50 percentage points).

The 12 ms start is a project preset. The original paper specifies the adaptive update rule without specifying this starting value. Campaign `live-20261125-142322-f8a512a6` used foreknowledge of the injected delay to choose a 37 ms start and is excluded from the baseline tables. All offers reached all 16 sinks. These scores use the upper timing bounds at honest application callbacks. D used 45 provisional send plans and zero weighted fallback sends. See `evaluation/cloudex-stress-summary.csv`, `cloudex-stress-arms.csv` and `cloudex-stress-changes.csv` for the pooled, per-repeat and per-change results. Run `python analyze_cloudex_stress.py results/live-20261125-142051-ac0b6d57` to verify and rebuild the three tables.

## GStreamer synchronized RTP playout

Campaign `live-20261125-160916-78bcb9b9` used the source snapshot `f4a9069`. Stock GStreamer 1.20.3 timestamped and played out application data on a shared NTP clock. The separate calibration trace tested nine jitter-buffer settings from 0 through 40 ms. The selected 15 ms setting passed the 5 ms synchronization and 40 ms deadline test on all 400 calibration offers.

The scored trace offered 500 irregular updates per arm to 16 sinks. All three arms used identical planned update times and three five-second path changes. Every update reached every sink and had a clock bound. GStreamer with the 15 ms buffer met both the 2 ms synchronization target and the 40 ms deadline on 500/500 offers. D met those targets on 491/500. At 1 ms with the same deadline, D passed 436/500 and calibrated GStreamer passed 321/500. The shipped 200 ms jitter buffer aligned all 500 offers within 1 ms and missed the 40 ms deadline on every offer. Maximum RTP presentation-time reconstruction error at the GStreamer sinks was below 12 microseconds.

This was one repeat. The TCP generator used seed 42 in all three scored arms. During the scored callbacks on sink-1, achieved TCP throughput averaged 311.6 Mbps for D, 201.4 Mbps for default GStreamer, and 192.5 Mbps for calibrated GStreamer. The callback and load counts are in `evaluation/gstreamer-comparison.csv`. The setting selection is in `evaluation/gstreamer-calibration.json`.

## Full GStreamer comparison

Campaign `live-20261125-164641-8d52fd76` completed nine scored runs on 16 sinks using the runner in snapshot `ed0ed39`. Each design ran three repeats of 2,000 irregular offers after 1,000 warmup offers per repeat. The sender-side path-change harness toggled 35 ms of delay on sink-1 every five seconds, 15 changes per repeat. Sink-16 had 25 ms of additional delay throughout. GStreamer used its own synchronized RTP playout and a shared NTP clock. The separate calibration trace again selected a 15 ms jitter buffer. The three arms rotated order and used the same planned offers and TCP seed in each repeat.

Out of 6,000 offers, D met the 40 ms deadline together with 1, 2 and 5 ms synchronization on 5,534, 5,860 and 5,901 offers respectively. Calibrated GStreamer met those targets on 4,046, 5,994 and 5,999 offers. The stock 200 ms setting synchronized all 6,000 offers within 1 ms and missed the 40 ms deadline on all of them. D skipped one offer. One calibrated GStreamer update reached 15 sinks. At the 1 ms threshold, timing bounds crossed the threshold on 303 updates for D and 1,942 for calibrated GStreamer. The respective counts definitely over 1 ms were 161 and 11.

In the first 500 ms after confirmed path changes, D met the 5 ms sync and 40 ms deadline on 487/559 offers. Calibrated GStreamer met them on 561/561. TCP throughput varied by repeat and is recorded per arm. Run `python analyze_gstreamer.py results/live-20261125-164641-8d52fd76` to verify and rescore the captures. The archived results are in `evaluation/gstreamer-full-summary.csv`, `evaluation/gstreamer-full-repeats.csv` and `evaluation/gstreamer-full-calibration.json`.
