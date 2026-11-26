# DISCO and SAGLU on Emulab
<!-- Authored experiment report -->

## When equal ping hides unequal delivery

**Research question.** Can a sender deliver the same update to several receivers within 1 or 2 ms of one another, while giving the slowest receiver at most 40 ms from update creation? This report follows an update from the sender’s scheduling decision to the first socket read at each receiver.

**The clearest experiment swaps the fast and slow forward paths while keeping both round trips at roughly 40 ms.** The correct sender action reverses. Across three runs, DISCO + PICO synchronized 886 of 900 updates within 1 ms and finished those updates within 40 ms. The SAGLU emulation finished all 900 within 40 ms. Its median receiver gap was 20.278 ms and zero updates met the joint target. Both systems could deliver promptly. Only DISCO tracked which destination needed the hold in this experiment.

| Question | Experiment to read | Finding |
| --- | --- | --- |
| Can a ping-based system achieve its own objective? | Static gap sweep and equal RTT | With a 20 ms symmetric forward-path difference, SAGLU brought the median run-level player RTT spread to 0.742 ms. The median gap between receiver reads was still 19.539 ms. |
| Can the scheduler follow changing paths? | Inversion, return-only, sawtooth, sampled cosine | DISCO met the strict joint target on 886, 900, 839 and 857 of 900 offers, respectively. |
| Where does compensation break down? | Random jitter and competing TCP | At 5 ms configured jitter, DISCO met the strict target on 75/900. Heavy competing traffic also caused completion misses. |
| Does a larger group stay aligned? | 2, 4, 8 and 16 receivers | At 16 receivers, DISCO achieved 898/900 strict successes. Its instrumented source process used a median 93.7% of one core. |

**Scope.** This is a live software implementation on one Emulab allocation with controlled path delays. The campaign covers 19 conditions, 114 runs and 34,200 measured group updates. Each condition contributes three paired repeats on the same allocation. The socket-read endpoint measures when software could first observe the update. Display timing, game outcomes, and hardware wire timestamps require different measurements.

## DISCO and PICO from probe to receiver

**Design origin.** The HotNets submission *Programmable Streaming Synchronization Through Packet Scheduling*, §§3.1 and 3.4, describes two mechanisms. Pause-and-burst gathers related packets before releasing them together. Delay compensation sends toward a distant receiver first and schedules copies for closer receivers later. The paper gives the compensation rule and leaves measurement strategy and update frequency open. Its §4.2 prototype evaluated pause-and-burst. This campaign exercises the second mechanism on diverging paths. [HotNets submission](https://chatgpt.com/library?file_id=libfile_5515b14726108191a07c7666cae04edc&account_id=personal)

**1. Measure and predict the forward delay.** The sender schedules two small probes per sink per update. A cooperating XDP stub timestamps the beacon at the receiver’s network ingress. PICO combines the observation with clock-offset information, estimates each forward delay and produces a plan for the upcoming update. The configuration uses per-path probe timing, weighted recovery after changes and early withdrawal of suspect estimates. With uncertain evidence, the recovery code can withdraw the old plan and temporarily apply zero holds. Two complete probe rounds that agree on a new slowest receiver with separated delay bounds can supply a provisional plan. A request carries 20 payload bytes and a reply carries 28. This design assumes the receiver’s stub and clock can be trusted. The application’s own socket-read timestamp is collected separately for scoring.

**2. Turn estimates into holds.** If the predicted forward delays are 10, 20 and 30 ms, PICO selects the 30 ms path as the reference. The intended holds are 20, 10 and 0 ms. In general, each hold equals the largest predicted forward delay minus that receiver’s predicted delay, quantized to the experiment’s 1 ms scheduling buckets. The receiver with the shortest path waits longest at the sender.

**3. Enforce spacing in the Linux sender queue.** The sender installs a per-message plan and obtains its acknowledgment. Tagged copies identify the coflow, message and receiver. The DISCO qdisc assembles the planned group, makes the reference copy eligible and records the moment it selects that copy for dequeue. It then schedules each remaining receiver relative to that observed dequeue. If the reference waits an extra 3 ms in the sender queue, the other copies’ eligibility times move with it. This protects the planned relative spacing and consumes 3 ms of the completion budget. Driver, NIC and downstream queues can still add delay.

**4. Observe the outcome.** In the three-sink example, ideal reads occur near 30 ms plus common overhead. A queueing spike on the 10 ms path after the last probe shifts one read late even if the qdisc executes the plan exactly. Receiver scoring therefore includes the effects of stale predictions, path variation, host scheduling and clock bounds. The present comparison measures the combined PICO and DISCO system. It does not isolate the contribution of first-dequeue anchoring by itself.

## SAGLU and the meaning of player ping

**Published system.** Zander, Leeder and Armitage introduced SAGLU in *Achieving Fairness in Multiplayer Network Games through Automated Latency Balancing*, ACM ACE 2005. SAGLU polls the game server’s player-ping table, selects the highest eligible latency and adds artificial delay for lower-latency players using FreeBSD dummynet. In §6.2.3 the authors used five-second adaptation and a 600 ms cap. Their fairness experiment measured Quake II bot kill rates. Our UDP experiment measures how that approach affects round-trip balance and forward delivery. [Paper and DOI](https://doi.org/10.1145/1178477.1178493)

| Design choice | This campaign |
| --- | --- |
| Feedback | Each ordinary UDP update elicits an application ACK. These pings come from the application’s UDP exchange. The sender timestamps transmission and ACK receipt on its own clock. These application RTTs supply the emulated player-ping table. |
| Update rule | At each five-second poll, average the latest available samples per player, up to 16. A measured ping below 600 ms is eligible. Remove the hold already counted in each RTT before calculating the replacement delay. Use integer milliseconds. |
| Enforcement | Stock Linux traffic control classifies update copies by destination and directs each player’s packets through a separate outbound netem queue. Each new setting remains installed until a subsequent poll changes it. |
| Substitutions | UDP player ACKs stand in for game-server pings. Linux netem stands in for dummynet. The 16-sample window, installed-hold accounting and placing the entire adjustment outbound describe this emulation. The original loopback testbed also had its own shaping calibration. |
| Measurement boundary | SAGLU decisions use only the player table and its installed settings. PICO, the receiver XDP stub and the DISCO sender qdisc belong to DISCO. Common receiver instrumentation supplies the offline score. |

**Worked example.** A has 10 ms forward and 30 ms return. B has 30 ms forward and 10 ms return. Both baseline RTTs are 40 ms. With these ideal values, SAGLU has no RTT difference to correct, so A reads about 20 ms earlier. Holding A’s outbound copy for 20 ms aligns both forward arrivals near 30 ms. That hold also raises A’s application RTT to roughly 60 ms. The same action can improve forward alignment and widen the player-ping spread. We report both metrics because the systems optimize different quantities.

## Testbed, workload and scoring

**Packet path.** One sender emits one UDP copy per receiver for each identified update. A router controls the forward and return branches independently. Most conditions use two receivers, A and B. The scaling cases use up to 16. In the TCP cases a separate sender competes for A’s forward branch. Receiver processes timestamp the first socket read of the matching copy. Separate management-path clock exchanges map each receiver’s local timestamp to an interval on the sender clock.

**Paired runs.** Each method first receives 100 warmup updates, followed by 300 measured offers. Nominal spacing is 40 ms, about 25 updates/s. The workload perturbs scheduled update times with a seeded offset of up to 45% of a period for interior updates. Each pair shares the planned offer times and IDs. The three repeat seeds are 73001, 73002 and 73003. Execution order reverses in the middle repeat. Pairing controls the application schedule. Runtime queueing, TCP sessions and random netem outcomes may differ across methods.

| Quantity | How it is counted |
| --- | --- |
| Receiver gap | Each first read has a lower and upper time bound. Take the largest upper time at one receiver minus the lower time at a different receiver. This conservative gap includes clock uncertainty. |
| Completion | Take the latest receiver’s upper time bound minus the sender’s update-creation time. This includes time spent preparing and holding copies. |
| Joint success | All receiver reads must have bounds, the gap must be ≤1 ms or ≤2 ms as indicated, and completion must be ≤40 ms. The denominator includes all 900 offers per method per condition. Skips, missing copies and unbounded reads cannot earn a confirmed success. |
| Distributions | Gap percentiles summarize updates with usable bounds. The cumulative distribution graphs divide by all offers. A curve can end below 100% if some offers lack a bounded gap. |
| Player RTT spread | Within each run, compute the median application RTT for each receiver. Report the largest minus the smallest of these medians. This measures ping balance over a run. |
| Recovery | Starting at the sender’s request for a path change, measure until the last read of the third consecutive successful update following router acknowledgment. Another change ends the opportunity to qualify. |

**Run validation.** The runner checked offer identities and matched schedules, required DISCO trace evidence, audited SAGLU poll decisions against the underlying application ACK samples, and checked router phase counts and restoration. Each of the 19 conditions has six verified runs. A nominal path change has a request-to-acknowledgment bracket. Timing it from the request includes that uncertainty.

## Which updates met both targets?

![Figure 1. Joint synchronization and completion across all 19 conditions.](deadlines.png)

**Reading Figure 1.** Each row is one condition. Teal denotes DISCO + PICO and orange the SAGLU emulation throughout the report. The first two panels count offers that met both the indicated receiver gap and the 40 ms deadline. The right panel counts on-time completion alone. A bar pools three runs and each black tick marks a single run. A short joint bar next to a full completion bar means the copies arrived on time but too far apart.

**Three rows explain why all panels matter.** During forward inversion SAGLU delivered 900/900 on time and synchronized 0/900 within 2 ms. In the 40 ms static-gap case DISCO synchronized 900/900 within 1 ms, yet the 45 ms slow path put every offer beyond the 40 ms budget. Under 1 ms jitter DISCO finished all 900 on time, while relaxing the gap from 1 to 2 ms raised successes from 333 to 693. A single median or a completion-only graph would hide these differences.

## Static paths and the two delay objectives

![Figure 2. Median receiver gap and player RTT spread as the path difference grows.](static-sweep.png)

**What changed.** The equal-path control sets both forward and return delays to 10 ms for each receiver. In the four gap tests A has 5 ms in each direction. B has 15, 25, 35 or 45 ms in each direction. For a forward gap of g, the unshaped RTT difference is therefore 2g. The outbound SAGLU emulation applies the RTT correction to one direction. DISCO requires only g of outbound hold. Figure 2 plots both outcomes. Dots show repeats and lines join the median run-level statistic.

| Forward gap | DISCO median read gap | SAGLU median read gap | SAGLU RTT spread¹ | DISCO / SAGLU within 40 ms |
| --- | --- | --- | --- | --- |
| 0 ms | 0.321 ms | 0.353 ms | 0.031 ms | 897 / 900 |
| 10 ms | 0.362 ms | 10.428 ms | 0.006 ms | 900 / 900 |
| 20 ms | 0.340 ms | 19.539 ms | 0.742 ms | 900 / 0 |
| 30 ms | 0.330 ms | 30.294 ms | 0.032 ms | 900 / 0 |
| 40 ms | 0.333 ms | 40.365 ms | 0.006 ms | 0 / 0 |

**What each point tests.** At zero gap, correction should be unnecessary. DISCO confirmed 897/900 strict successes and skipped three updates. SAGLU confirmed 601/900 at 1 ms and all 900 at 2 ms. A 10 ms gap leaves ample deadline headroom and exposes SAGLU’s residual forward gap even when every offer finishes on time. At 20 ms, the SAGLU median gap grows to 19.539 ms while its player RTTs are closely balanced. At 30 ms, DISCO still meets both strict targets on every offer with only 5 ms of nominal headroom beyond B’s forward delay. At 40 ms, even immediate transmission on B takes 45 ms, so synchronized reads alone cannot satisfy the deadline.

¹ Table entries for read gap are pooled medians. RTT spread is the median of three run-level spreads. These aggregation methods can give different values from the lines in the figure.

## Identical RTTs, then a reversal

**Equal-RTT control.** Set A to 10 ms forward and 30 ms return, and B to 30 ms forward and 10 ms return. With no change during the run, even an arbitrarily frequent ping poll sees the same ideal 40 ms RTT for both. SAGLU’s measured median run-level player RTT spread was 0.011 ms, yet its pooled median read gap was 20.312 ms. DISCO’s corresponding values were 20.003 ms and 0.345 ms. DISCO confirmed 900/900 strict joint successes. SAGLU confirmed 0/900. This control isolates the directional information missing from equal pings.

![Figure 3. Forward-path inversion with nearly constant RTT, repeat 1.](forward-inversion-timeline.png)

**What changed.** At 3 s the router swaps A’s and B’s forward and return delays. At 6 s it restores them. Both RTTs stay near 40 ms, but the correct hold moves from A to B and back. Read each timeline from top to bottom. The top panel shows configured B-minus-A differences by direction and PICO’s forward estimate. The middle shows the hold for A only. Zero hold for A can mean that B is now being held. The bottom shows individual receiver-gap bounds.

**Result.** DISCO achieved 886/900 at both joint thresholds and recovered a three-update strict streak after all six switches. Its median gap was 0.329 ms, but the p99 was 40.267 ms. The reversal makes a stale hold especially costly because the previously fast receiver has become slow. The timeline illustrates one repeat. The percentiles pool all three.

## Changing only the return path

![Figure 4. A reverse-path change with the forward paths held fixed, repeat 1.](return-only-timeline.png)

**Why this test matters.** The ideal forward hold is constant. A remains 10 ms forward and B remains 30 ms forward. The reverse delays start at 10 and 30 ms, swap to 30 and 10 ms at 3 s, then return at 6 s. Receiver alignment calls for a 20 ms hold on A throughout. An RTT-based controller sees the underlying RTT difference move from 40 ms to zero and back.

**Reading Figure 4.** The configured return difference changes sign in the top panel while the configured forward difference stays flat. Follow the estimate and the hold in the next panel, then check the receiver observations. This specifically tests whether changes on the ACK path disturb delivery in the forward direction.

**Result.** DISCO met both joint targets on 900/900 updates. Its median gap was 0.351 ms and p99 was 0.666 ms. SAGLU confirmed 0/900 at either joint target and 374/900 on completion alone, with a median gap of 20.413 ms. The test combines an RTT-based policy, a five-second poll and outbound shaping. The fixed equal-RTT control on the preceding page isolates the information limitation even with steady paths.

## Repeated steps on a sawtooth path

![Figure 5. Repeated increases and a sharp reset of A’s forward delay, repeat 1.](sawtooth-timeline.png)

**What changed.** A’s forward delay cycles through 5, 12, 19, 26 and 33 ms, one level per second, then repeats. Its return delay is 40 ms minus its forward delay. B stays at 20 ms each way. The forward ordering crosses near the middle of each ramp. The reset jumps from 33 back to 5 ms. Both receivers retain a nominal 40 ms RTT.

**Why the graph matters.** A single inversion tests whether the system can switch references once. The sawtooth asks whether it can keep up through repeated increases, crossings and an abrupt reset. The middle panel shows how A’s required hold shrinks toward zero as A slows. The bottom panel shows the transient cost of following successive changes.

**Result.** DISCO finished all 900 offers within 40 ms. Of those, 839 (93.2%) met the 1 ms gap and the same 839 met the 2 ms gap. SAGLU finished 898 within 40 ms, with zero strict successes and 76 at 2 ms. One phase brings the nominal forward paths to 19 and 20 ms, making occasional loose successes plausible even with equal pings. DISCO’s pooled median was 0.349 ms and its p99 was 7.585 ms. All 27 actual changes across the three repeats were followed by a confirmed DISCO three-update strict streak.

## Reversals and plateaus on a sampled cosine

![Figure 6. A sampled cosine delay profile with unequal steps and repeated levels, repeat 1.](cosine-timeline.png)

**What changed.** The runner applies A’s forward sequence 5, 14, 29, 29 and 14 ms twice at one-second intervals. As with the sawtooth, A’s return delay completes a nominal 40 ms RTT, and B remains at 20 ms each way. This is a discrete approximation to a cosine. Two adjacent 29 ms phases leave the path unchanged.

**Why the graph matters.** Equal RTT is maintained while the necessary hold varies in direction and magnitude. The repeated level gives the estimator a chance to settle. Unequal step sizes reveal why a system can have both a small typical error and a large error on a few updates.

**Result.** DISCO completed every offer by 40 ms and met both joint targets on 857/900 (95.2%). SAGLU finished 899/900 within the deadline and confirmed zero joint successes. DISCO’s median gap was 0.341 ms and its p99 was 15.387 ms. The sawtooth had fewer strict successes, yet a smaller p99. The two statistics describe different aspects of performance. Across repeats, all 21 actual cosine changes produced a DISCO three-update strict streak. Repeated identical levels were excluded from that count.

## How long do errors persist?

![Figure 7. Cumulative receiver-gap distributions across all offers in the dynamic tests.](dynamic-cdf.png)

**Read the distribution.** Pick a gap on the horizontal axis and read the fraction of all offered updates confirmed at or below it. The horizontal scale expands small gaps and compresses large ones. These curves pool the three repeats and use the gap alone. Use Figure 1 to add the completion requirement. For inversion, DISCO’s low median and long upper tail coexist. In the return-only case even its p99 remains below 1 ms.

![Figure 8. Fraction of path changes followed by three consecutive strict joint successes.](recovery.png)

**Read recovery as a streak.** Time zero is the request for the router change. A curve rises when the third consecutive update meets both 1 ms and 40 ms. DISCO reached that point after 6/6 inversions, 6/6 return-only changes, 27/27 sawtooth changes and 21/21 cosine changes. Median times were 198, 149, 216 and 202 ms, respectively. SAGLU recorded no qualifying streak in these four cases. The display covers one nominal change interval per panel.

**Why both graphs matter.** Figure 7 answers how often an update sees a given gap. Figure 8 answers how soon a run produces a sustained sequence of successes. In particular, the 149 ms return-only value includes the time needed to observe three updates even though DISCO met the target throughout. It cannot be interpreted as 149 ms of disruption.

## Jitter, loss and the cost of a missing copy

![Figure 9. Gap distributions under forward-path jitter, random loss and competing TCP.](stress-cdf.png)

**Setup.** Start from the equal-RTT 10/30 ms forward paths and 30/10 ms return paths. Apply one impairment at a time on A’s forward branch. The first two panels add normally distributed netem delay variation with a 1 or 5 ms jitter parameter. The third independently drops packets with 1% configured probability. The last two panels add competing TCP, detailed on the next page. Matching application schedules leaves each run with its own network impairment realizations.

| Impairment on A | Why run it? | DISCO result per 900 offers | SAGLU result per 900 offers |
| --- | --- | --- | --- |
| 1 ms jitter | Variation is comparable to the strict target. Can estimating the mean path protect individual updates? | 333 at 1 ms + 40 ms, 693 at 2 ms + 40 ms, all 900 on time. Median gap 1.265 ms. | Zero at either joint target, all 900 on time. Median gap 20.362 ms. |
| 5 ms jitter | Larger per-packet variation tests the limit of predicting the next copy’s transit time. | 75 strict, 190 loose, 798 on time. Median gap 5.065 ms and p99 17.393 ms. | Zero at either joint target, all 900 on time. Median gap 20.140 ms. |
| 1% random loss | All-receiver synchronization requires every copy. How many offered updates actually qualify? | All receivers read 887. All 887 met the strict joint target. The offered-update success rate is 98.6%. | All receivers read 895. Zero met the strict or loose joint target. |

**Why this graph matters.** A visibly wider distribution under jitter shows the gap remaining after compensation. Under loss the curve can stop below 100% because some groups have no complete read set. Crediting only delivered updates would turn DISCO’s 887/900 into 887/887 and hide the service interruption. These independent three-run samples do not establish a loss-rate difference between systems.

## Bursty TCP on the fast branch

![Figure 10. Joint success versus achieved TCP throughput and offered versus achieved load.](tcp-load.png)

**Setup and purpose.** A competing TCP workload travels from sink-15 through the router to sink-1, sharing A’s 100 Mb/s forward branch. At 50 Mb/s offered load the generator asks for half of link capacity. At 150 Mb/s it asks for more than capacity. Bursts can make the nominally fast path slow after PICO predicts a hold. A traffic-ready signal starts the common warmup after sender and receiver setup. The table reports achieved TCP throughput in complete sampling windows within A’s measured receipt interval, and successes out of 300 offers per run. D is DISCO and S is SAGLU.

| Offered Mb/s | Repeat | Achieved Mb/s, D / S | ≤1 ms + 40 ms, D / S | 40 ms alone, D / S |
| --- | --- | --- | --- | --- |
| 50 | 1 | 12.4 / 15.8 | 256 / 0 | 259 / 172 |
| 50 | 2 | 0.2 / 0.2 | 298 / 0 | 300 / 300 |
| 50 | 3 | 0.7 / 0.5 | 299 / 0 | 300 / 300 |
| 150 | 1 | 92.2 / 93.3 | 5 / 0 | 10 / 0 |
| 150 | 2 | 53.3 / 47.2 | 135 / 0 | 139 / 160 |
| 150 | 3 | 0.9 / 1.1 | 294 / 0 | 300 / 300 |

**What the graph adds.** Each dot is a run. The left panel places synchronization success against the throughput that TCP actually achieved. The right panel shows how far this was from offered load. At 150 Mb/s offered, DISCO’s strict count ranged from 5/300 at 92.2 Mb/s achieved to 294/300 at 0.9 Mb/s. Pooling gives 434/900 strict, 436/900 loose and 449/900 on time. SAGLU recorded 0, 0 and 460. At 50 Mb/s offered the corresponding counts were 853, 853 and 859 for DISCO, and 0, 0 and 772 for SAGLU.

**Interpretation.** The bursty workload produced widely different utilization even at the same offered rate. Independent sessions also achieved slightly different loads between the methods. The six paired repeats across these two settings illustrate queueing sensitivity. They cannot locate a precise utilization threshold or establish fairness to unrelated TCP flows.

## Scaling the receiver group

![Figure 11. Receiver gap, instrumented sender CPU and extra probe payload versus group size.](scale.png)

**Setup.** Use the same nominal 25 updates/s and increase the number of destinations per update. Space forward delays from 10 to 30 ms, rounded to whole milliseconds. Give every receiver a 10 ms return path. Under these conditions an RTT difference directly reflects a forward difference. This gives ping balancing a favorable control while testing how much synchronization and feedback cost grow with group width.

| Receivers | ≤1 ms + 40 ms, D / S | ≤2 ms + 40 ms, D / S | Source CPU %, D / S | Probe bytes/update, D / S |
| --- | --- | --- | --- | --- |
| 2 | 900 / 634 | 900 / 900 | 11.0 / 2.8 | 192 / 0 |
| 4 | 900 / 429 | 900 / 899 | 20.9 / 4.8 | 384 / 0 |
| 8 | 900 / 300 | 900 / 898 | 48.5 / 7.6 | 768 / 0 |
| 16 | 898 / 470 | 900 / 896 | 93.7 / 12.7 | 1536 / 0 |

**Why run all four sizes?** Two receivers establish the simplest favorable case for SAGLU, which meets the 2 ms joint target on all 900 offers. Four and eight add intermediate path delays and more participants whose read can determine the group maximum. DISCO meets both targets on all 900 at both sizes. SAGLU’s strict counts fall to 429 and 300, while the loose counts stay close to 900. At 16, DISCO misses the strict bound twice and SAGLU’s strict count rises again. Three repeats do not support a monotonic SAGLU scaling trend.

**Read the tail and the cost together.** At 16, the pooled median read gap favors SAGLU (0.576 ms versus DISCO’s 0.664 ms), while the p99 favors DISCO (0.902 ms versus 1.643 ms). Figure 11’s points are per-run statistics and its lines connect their medians. CPU measures source-process time, including source instrumentation, threads and terminated child processes, relative to one core. It excludes kernel work charged elsewhere. Probe bytes count extra request and reply payloads only. SAGLU still sends ordinary application ACKs. DISCO’s 1,536 payload bytes per update at 16 receivers correspond to about 38.4 kB/s at the nominal update rate.

## What changed after checking the comparison

**The cleanest claim is about information.** In the original equal-RTT control every SAGLU poll chose zero hold for both players. Both nominal RTTs were 40 ms, yet the median receiver read gap was 20.312 ms. DISCO’s median was 0.345 ms. On the inversion, sawtooth and cosine paths the 1 ms + 40 ms counts were 886, 839 and 857 out of 900. SAGLU reached zero at this strict threshold, although it reached 76/900 at the 2 ms threshold on the sawtooth. Fixed nominal RTT allows small fluctuations in measured application RTT.

**The 20 ms symmetric-gap failure was specific to the outbound shaping convention.** In the original sweep, the measured hold on A ranged from 39 to 41 ms. The observed forward gap reversed sign in the ideal path calculation. In a fresh three-pair test, applying half the inferred RTT difference to outbound traffic produced 19.5–20 ms holds. Both systems passed the strict joint target on 900/900. A median gap of 0.550 ms for this control and 0.384 ms for DISCO supports the same pass-count conclusion. The half-outbound control adds no artificial delay to ACKs. It tests a design choice and does not establish how the original SAGLU deployment divided delay between directions.

**During a return-path swap, polling determines when mistakes occur.** The correct forward hold remained 20 ms. Reverse paths changed at 3 and 6 s, while SAGLU polled at approximately 0.1, 5.1 and 10.1 s after the first measured offer. The half-outbound controller kept its useful hold for the first part of the swap, removed it at the 5.1 s poll and restored it near 10.1 s. It passed 157/222 strict offers created during the acknowledged swapped phase and 141/450 after restoration. Across all phases it achieved 524/900 strict, 526/900 at 2 ms and 900/900 on completion alone. DISCO achieved 900/900 on all three. The phase table assigns offers by their creation time; router-transition brackets remain separate.

**Recovery and scoring.** The median time to a third consecutive strict success was 198 ms for inversion, 216 ms for sawtooth and 202 ms for cosine. Individual sawtooth recoveries ranged from 173 to 286 ms. Return-only had a 149 ms median despite continuous success. A blank SAGLU recovery means no qualifying three-update streak. The denominator is every offered update, including skipped sends. Clock bounds certify the first socket reads under the calibration assumptions.

## Jitter limits, cost and outstanding claims

| Original asymmetric jitter | Median receiver gap | ≤1 ms + 40 ms | ≤2 ms + 40 ms | ≤5 ms + 40 ms | 40 ms alone |
| --- | --- | --- | --- | --- | --- |
| DISCO, 1 ms | 1.265 ms | 333/900 | 693/900 | 898/900 | 900/900 |
| DISCO, 5 ms | 5.065 ms | 75/900 | 190/900 | 444/900 | 798/900 |
| SAGLU full outbound, 1 ms | 20.362 ms | 0/900 | 0/900 | 0/900 | 900/900 |
| SAGLU full outbound, 5 ms | 20.140 ms | 0/900 | 0/900 | 0/900 | 900/900 |

**What the stress rows show.** In these five original stress tests the paths already hid a 20 ms forward difference from player ping before impairment. Their distinct jitter, loss and congestion outcomes characterize DISCO under those conditions. Counting each zero joint-success result for SAGLU as an independent impairment-specific weakness would overstate the evidence. The observed 20.140 ms median at 5 ms jitter is the SAGLU measurement. Source holds can address predictable downstream delays, while a per-packet queue spike after transmission remains outside sender control. The experiment supplies no frequency estimate for jitter in deployed Wi-Fi or cellular networks.

**What the common-return controls show.** With 2, 4, 8 and 16 receivers, SAGLU achieved 900, 899, 898 and 896 loose joint successes out of 900, respectively. Its strict counts were 634, 429, 300 and 470. DISCO reached 900 at 2 ms in all four cases and 900, 900, 900 and 898 at 1 ms. Thus path asymmetry by itself is too broad a condition for explaining failure. The important question is whether the RTT differences reveal the forward differences.

**What requires a separate experiment.** Downstream TCP tested congestion on A’s branch. The 150 Mb/s setting produced 0.9–92.2 Mb/s achieved goodput for DISCO, so the pooled count describes those three runs at their actual loads. Sender-queue coexistence requires competing traffic through the same outgoing qdisc and evidence of both update success and background service. A PICO-plan replay through Linux ETF and DISCO can isolate sender enforcement under matched conditions. CPU at 16 receivers was 93.7% of a core with instrumentation, and 1,536 bytes/update counted probe payload in both directions. Neither figure establishes the production CPU cost. Two logical sites on one Emulab allocation can test specified inter-site delay profiles. Site diversity in deployment remains unmeasured.

**Audit files.** [Matched-run scores](../saglu-review-controls/review-trials.csv) · [Gap-only and joint totals](../saglu-review-controls/review-summary.csv) · [Return-path phase counts](../saglu-review-controls/review-phases.csv)

## What the experiments establish

**Forward and return delay play different roles.** The stationary equal-RTT test shows that equal pings can coexist with a persistent 20 ms forward delivery gap. The inversion forces the correct sender action to switch while nominal RTT stays fixed. The return-only test keeps that action unchanged while reversing the RTT signal. Together these controls explain why forward measurements help in this topology. The common-return scaling test shows when ping is genuinely informative.

**There are two distinct limits.** First, propagation sets a floor on completion. A 45 ms path makes a 40 ms budget infeasible even with excellent alignment. Second, an unpredictable delay after the probe can break alignment while the application deadline remains feasible. In the 1 ms jitter case all 900 DISCO updates finished on time, yet only 333 arrived within the strict gap. The two limits call for different application decisions.

**The claim supported here.** On this controlled allocation, the integrated PICO estimator and DISCO qdisc frequently align receiver socket reads within 1 ms while meeting 40 ms when path differences are stable or trackable. Their advantage over application-ping balancing is clearest under asymmetric paths. The measurements also quantify degradation under jitter, congestion and larger groups.

**Boundaries on the evidence.** Three run pairs per condition give a view of repeatability. The 900 updates within a condition share those runs and can be correlated, especially around a path change. A controlled router, repeated step patterns, one allocation, one application schedule and one group per update limit generalization. The overhead numbers include instrumentation. These tests do not measure game fairness, display deadlines, fleet-scale CPU cost or performance across independent geographic sites.

**What remains unresolved.** The head-to-head comparison varies feedback, update cadence and sender enforcement together. A separate control could feed the same PICO hold plan to per-packet timed sending and DISCO during a delayed reference dequeue. A real application could measure the fraction of updates usable by every participant in the same tick or frame. Both questions are distinct from SAGLU’s published ping-based design.

## Exact results for static and changing paths

Each row pools 900 measured offers. “All read” counts updates observed by every receiver. “Bounded” counts updates with usable cross-clock intervals. The three target columns count offers. Time units in column headings are milliseconds. The p50 and p99 gap in milliseconds use bounded offers only.

| Condition | Method | All read | Bounded | ≤1 + 40 | ≤2 + 40 | ≤40 alone | p50 gap | p99 gap |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| forward-inversion | DISCO | 900 | 900 | 886 | 886 | 886 | 0.329 | 40.267 |
| forward-inversion | SAGLU | 900 | 900 | 0 | 0 | 900 | 20.278 | 20.440 |
| return-only | DISCO | 900 | 900 | 900 | 900 | 900 | 0.351 | 0.666 |
| return-only | SAGLU | 900 | 900 | 0 | 0 | 374 | 20.413 | 21.541 |
| equal | DISCO | 897 | 897 | 897 | 897 | 897 | 0.321 | 0.479 |
| equal | SAGLU | 900 | 900 | 601 | 900 | 900 | 0.353 | 1.535 |
| gap-10 | DISCO | 900 | 900 | 900 | 900 | 900 | 0.362 | 0.638 |
| gap-10 | SAGLU | 900 | 900 | 0 | 0 | 900 | 10.428 | 10.584 |
| gap-20 | DISCO | 900 | 900 | 900 | 900 | 900 | 0.340 | 0.629 |
| gap-20 | SAGLU | 900 | 900 | 0 | 0 | 0 | 19.539 | 21.507 |
| gap-30 | DISCO | 900 | 900 | 900 | 900 | 900 | 0.330 | 0.549 |
| gap-30 | SAGLU | 900 | 900 | 0 | 0 | 0 | 30.294 | 30.554 |
| gap-40 | DISCO | 900 | 900 | 0 | 0 | 0 | 0.333 | 0.574 |
| gap-40 | SAGLU | 900 | 900 | 0 | 0 | 0 | 40.365 | 40.638 |
| equal-rtt | DISCO | 900 | 900 | 900 | 900 | 900 | 0.345 | 0.567 |
| equal-rtt | SAGLU | 900 | 899 | 0 | 0 | 899 | 20.312 | 20.469 |
| sawtooth | DISCO | 900 | 900 | 839 | 839 | 900 | 0.349 | 7.585 |
| sawtooth | SAGLU | 900 | 900 | 0 | 76 | 898 | 10.473 | 17.512 |
| cosine | DISCO | 900 | 900 | 857 | 857 | 900 | 0.341 | 15.387 |
| cosine | SAGLU | 900 | 899 | 0 | 0 | 899 | 8.065 | 16.479 |

A gap-only success may miss completion. For example, DISCO met the 1 ms gap alone on all 900 offers in gap-40. For SAGLU in equal-rtt, all 900 were delivered and 899 had usable bounds. This is why delivery and confirmed completion are counted separately.

## Exact results for stress and scale

Each row pools 900 offers. “≤1 + 40” requires a gap of at most 1 ms and completion within 40 ms. “≤2 + 40” uses the 2 ms tolerance. A group with a missing receiver contributes to the denominator. Percentiles apply only to the bounded groups.

| Condition | Method | All read | Bounded | ≤1 + 40 | ≤2 + 40 | ≤40 alone | p50 gap | p99 gap |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| jitter-1 | DISCO | 900 | 900 | 333 | 693 | 900 | 1.265 | 4.170 |
| jitter-1 | SAGLU | 900 | 900 | 0 | 0 | 900 | 20.362 | 23.239 |
| jitter-5 | DISCO | 900 | 900 | 75 | 190 | 798 | 5.065 | 17.393 |
| jitter-5 | SAGLU | 900 | 900 | 0 | 0 | 900 | 20.140 | 30.643 |
| loss-1pct | DISCO | 887 | 887 | 887 | 887 | 887 | 0.350 | 0.624 |
| loss-1pct | SAGLU | 895 | 895 | 0 | 0 | 895 | 20.291 | 20.455 |
| tcp-50 | DISCO | 900 | 900 | 853 | 853 | 859 | 0.353 | 56.892 |
| tcp-50 | SAGLU | 898 | 898 | 0 | 0 | 772 | 20.307 | 163.461 |
| tcp-150 | DISCO | 898 | 898 | 434 | 436 | 449 | 0.598 | 68.892 |
| tcp-150 | SAGLU | 898 | 898 | 0 | 0 | 460 | 20.380 | 240.703 |
| scale-2 | DISCO | 900 | 900 | 900 | 900 | 900 | 0.297 | 0.506 |
| scale-2 | SAGLU | 900 | 900 | 634 | 900 | 900 | 0.378 | 1.192 |
| scale-4 | DISCO | 900 | 900 | 900 | 900 | 900 | 0.396 | 0.647 |
| scale-4 | SAGLU | 900 | 900 | 429 | 899 | 899 | 1.119 | 1.527 |
| scale-8 | DISCO | 900 | 900 | 900 | 900 | 900 | 0.497 | 0.740 |
| scale-8 | SAGLU | 900 | 899 | 300 | 898 | 898 | 1.342 | 1.571 |
| scale-16 | DISCO | 900 | 900 | 898 | 900 | 900 | 0.664 | 0.902 |
| scale-16 | SAGLU | 900 | 900 | 470 | 896 | 896 | 0.576 | 1.643 |

**A median can conceal a missed deadline.** In tcp-150, DISCO’s median gap was 0.598 ms. Only 434/900 offers met both strict targets. Of 503 offers confirmed within the 1 ms gap alone, 69 failed the joint test. To interpret this condition, use the run-level load measurements in Figure 10 alongside the group-level percentiles.

## Sources and reproduction

**Paper lineage.** *Programmable Streaming Synchronization Through Packet Scheduling*, HotNets submission, §§3.1, 3.4 and 4.2, defines delay compensation, dynamic calendar scheduling and the prototype’s scope. Zander, Leeder and Armitage, *Achieving Fairness in Multiplayer Network Games through Automated Latency Balancing*, ACM ACE 2005, describes SAGLU and its evaluation in §§4–6. [SAGLU paper](https://doi.org/10.1145/1178477.1178493)

| To inspect | Files in the project |
| --- | --- |
| Test settings and pairing | saglu_matrix.py defines forward and return phases, jitter, loss and load. saglu_suite.py runs the pairs and checks schedules. test-matrix.csv gives the full per-receiver configuration and job for every test. |
| DISCO datapath and PICO control | sch_disco.c and disco_calendar.h implement the sender queue. pico_disco_worker.py, pico_scheduled_probes.py and pico_change_predictor.py implement the measurement and decision path. |
| SAGLU control and audit | saglu_sender.py implements player history, polling and per-destination shaping. analyze_saglu.py replays poll inputs and checks applied settings. |
| Offline scoring and plots | pico_access_metrics.py computes bounded receiver gaps and completion. plot_saglu_suite.py pools the three repeats and generates the 11 source figures. |
| Aggregated evidence | summary.csv gives condition totals and percentiles. repeats.csv gives counts, RTT balance, CPU, probe bytes and achieved load per trial. changes.csv records each actual transition and recovery streak. |
| Individual runs | jobs.json maps cases to raw runs under results/live-<job>. Each rep-<repeat>-<method>/arm holds its run.json, manifest.csv, receipts.csv and socket-access.csv. status.csv records completion. Primary TCP rows use only the jobs in jobs.json. |

**To reproduce a headline count.** Find the forward-inversion job in jobs.json. For each of its three DISCO arms, open socket-access.csv. Keep the entire offer list as the denominator. Count rows with gap_high_ms ≤ 1 and completion_high_ms ≤ 40, treating blanks as unconfirmed. Summing the counts gives 886 of 900. Repeat for the SAGLU arms to obtain 0 of 900. Counting completion_high_ms ≤ 40 alone gives 900 for SAGLU. This uses the same independent scoring path for both systems.

**Data and figures.** [Full test matrix](test-matrix.csv) · [Condition totals](summary.csv) · [Individual repeats](repeats.csv) · [Path-change recovery](changes.csv) · [Original vector figures](DISCO-SAGLU-figures.pdf)
