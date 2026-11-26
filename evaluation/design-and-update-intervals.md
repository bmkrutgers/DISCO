# Why DISCO designs differ

The 40 ms application interval was common to the earlier comparisons. It gave all designs 25 offers per second. The differences at that interval came from how each design measured delay, accepted a send plan, and released packets. Several mechanisms changed together across campaigns. Comparisons within one campaign give stronger evidence than comparisons across campaigns.

| Design at 40 ms | What the logs show |
|---|---|
| Basic DISCO, barrier and early predictor in the same campaign | Basic DISCO skipped 41 of 3,000 offers. The barrier skipped 864, including 773 marked stale. The early predictor skipped 901, including 749 marked stale and 56 marked predicted change. The freshness rule checked the oldest probe against 250 ms and could wait up to 4 ms. Most missed offers in these two designs came from rejecting the available plan. |
| Continuous probes with an extra round per application batch | Of 1,000 offers, 767 were confirmed within 1 ms, 179 had timing bounds that crossed 1 ms, and 46 were confirmed over. Continuous probing and batch-linked probes changed together. The logs cannot distinguish their individual effects on timing precision. |
| Weighted recovery | With continuous batch-linked probes, seven of 1,000 offers were skipped, all isolated. The run met both 5 ms sync and the 40 ms deadline on 985 offers. Only two offers used a weighted plan. The full 98.5% cannot be credited to that fallback alone. |
| Scheduled pair with weighted recovery | All 32,000 scheduled replies arrived before their intended tick. The target table was ready at the tick on 717 of 1,000 offers. This design met the joint target on 985 offers. It had 818 confirmed within 1 ms, 150 uncertain at 1 ms, and 25 confirmed over 1 ms. |
| CloudEx-style release, same campaign as scheduled DISCO | The receiver waits until the release target if the payload is already available. A late payload can only be released after it arrives. With no added delay on sink-1, 496 of 497 offers met the joint target. With 20 ms added, 124 of 498 did. Five offers created inside a path-change timing bracket were excluded from this breakdown. Across all 1,000 offers, 998 met the 40 ms deadline and 624 also met 5 ms sync. This is the project's implementation of the baseline. |
| Adaptive probes in the earlier high-delay experiment | The completed adaptive arm confirmed 961 of 1,000 offers within 1 ms. It used 80 ms added forward delay and a 95 ms application budget. It cannot establish how adaptive probing compares on the compact burst workload. |
| Two, three and four compact priority probes | Across two repeats of 1,000 offers each per setting, the joint scores were 96.05%, 95.70% and 95.85%. Every probe received a reply. All 26, 37 and 39 skipped offers respectively were marked withdrawn. Two probes had fewer skipped offers and sent fewer probes. These runs held priority on for every arm. |

## Where the time goes

The burst sender sends one round to all 16 sinks and waits 10 ms before the next round. It calibrates the receiver clocks before and after a burst. In the two-round captures the median time from the previous report to the first probe was 88.8 ms. Sending the two rounds spanned 10.4 ms. The last reply followed the last send by 10.7 ms, and publication followed that reply by 86.3 ms. These are separate medians from the sender's clock. Four rounds stretched the send span to 31.2 ms. More samples per report therefore also meant a longer interval between reports.

DISCO can reuse a valid table across updates. After the slowest path changes, an update can use the old holds before PICO detects the change. Once PICO withdraws that table, basic DISCO skips offers until it has a usable replacement. Those are two distinct failure modes. During such a window, a faster application can offer several updates before the next report. The percentage that miss also depends on how long those windows occupy in the run.

For example, when sink-1 gains 20 ms of additional delay, it becomes slower than sink-16, whose added delay stays at 10 ms. A valid table makes DISCO release the packet for the slowest sink first and hold faster copies at the sender. Until the table changes, the old plan can still hold the copy for sink-1. A complete priority round gives PICO a sample for every sink. The present experiments did not toggle priority in isolation, so its independent gain remains unknown.

The historical counts and campaign identifiers are in [design-diagnostics.csv](design-diagnostics.csv). The probe-count comparison is in [burst-rounds-performance.csv](burst-rounds-performance.csv).

## Live test of update frequency

The application offered updates every 20, 40 or 80 ms. Each setting used two 20-byte priority probes per sink per burst, 16 sinks, a 40-second warmup and a 40-second measurement window. Sink-1 changed between 0 and 20 ms of added delay every five seconds, seven times per run. Sink-16 kept 10 ms of added delay. Two fresh repeats used the same TCP workload seed across intervals within each repeat. Each row pools every offered update from those repeats. The 40 ms deadline was scored offline for all three intervals.

| Update interval | Offers | Confirmed 1 ms sync | Confirmed 40 ms deadline | Both 5 ms sync and 40 ms deadline | Completion within one update interval | Skips | Longest skip streak |
|---|---|---|---|---|---|---|---|
| 20 ms | 4000 | 89.65% | 98.55% | 96.05% | 48.17% | 57 | 5 |
| 40 ms | 2000 | 89.60% | 98.50% | 95.85% | 98.50% | 28 | 3 |
| 80 ms | 1000 | 90.30% | 98.40% | 96.30% | 98.40% | 14 | 2 |

### Misses after a path change

The first 500 ms after each confirmed switch cover about one tenth of the 5-second path state. The other-time column includes the initial stable period and the remainder of each state. Offers created inside a router change timing bracket are listed separately.

| Interval | Joint misses / offers in first 500 ms | Joint misses / offers at other times | Joint misses / offers inside change bracket | Joint misses / sends using the old slowest sink after a switch |
|---|---|---|---|---|
| 20 ms | 149 / 350 | 1 / 3638 | 8 / 12 | 92 / 92 |
| 40 ms | 73 / 168 | 5 / 1824 | 5 / 8 | 45 / 45 |
| 80 ms | 34 / 84 | 3 / 912 | 0 / 4 | 20 / 20 |

All 14 switches at each interval produced a report identifying the new slowest sink.

The interval sweep measured the compact burst design. Other designs were compared historically at 40 ms. Their ranking at 20 or 80 ms remains unmeasured. Results by repeat, actual creation spacing, and measured TCP load are in [app-interval-diagnostics.csv](app-interval-diagnostics.csv).
