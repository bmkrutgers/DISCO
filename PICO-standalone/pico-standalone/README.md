# PICO for trusted receivers

PICO measures forward delay from the common router to each receiver. It runs in user space and needs Python 3.8+ on the Ubuntu controller and all remote nodes, Linux kernel receive timestamps on each sink, and SSH access to the five reserved nodes. The included inventory uses the current Emulab experiment addresses. PICO can run on an allocation with ordinary Linux queues.

## Run from the Ubuntu VM

```bash
tar -xzf PICO-standalone.tar.gz
cd pico-standalone
python3 -m unittest -v test_pico
python3 run_pico.py --output results/first
python3 read_shadow.py results/first
```

Use a fresh output directory for each run. The unit tests include a Linux-only, three-sink loopback test using real UDP sockets. For the cluster run, SSH host keys must already be accepted on the VM. Set `PICO_USER` or `PICO_SSH_KEY` if needed. Edit `emulab.json` for a new allocation. The controller streams the Python workers over SSH. Only the router and the three sinks exchange data-path probes. The source supplies a common clock through its management interface.

## Measurement and interface

1. Before probing, each participating host samples the source clock 24 times on the management network. For each host, the tightest valid four-timestamp exchange gives an offset interval in nanoseconds. The offset is source time minus local time.
2. The router sends one UDP probe on each branch every 200 ms under normal conditions. Its timestamp is taken in user space immediately before send. Each sink returns its Linux kernel RX timestamp with the session nonce and sequence number. The router records when it receives the report. It waits up to 400 ms per round.
3. PICO computes forward delay as sink RX time minus router send time, plus the sink offset minus the router offset. The estimator intersects the clock-derived interval with the time from zero to the matching echo's return on the router clock. It uses the midpoint of the intersection and rejects disjoint intervals. The measurement includes the router send path and any delay applied by the branch egress queue. It starts upstream of that queue. It does not measure time spent in a shared DISCO queue by a forwarded application packet.
4. The trusted-direct estimator uses the latest complete round. Every published vector contains one fresh observation per receiver. A missing, invalid, or future report suppresses publication for that round. Versions increase within a session.
5. The controller writes one versioned JSON object per line to `delays.jsonl` as it arrives. Consumers use `schema`, `session`, `version`, `decision_router_ns`, and the per-sink dictionaries `delay_ns`, `clock_low_ns`, `clock_high_ns`, and `probe_age_ns`. Times use nanoseconds. The published interval incorporates clock-offset uncertainty and the matching echo timing, assuming steady clocks. The observation log also retains the original clock-only interval. Host scheduling, path variation and timestamp placement can add error outside it. Probe age runs from the router send call to its decision.

`observations.jsonl` retains each round, including missing reports, the raw timestamps, report availability, and the published vector. `clock-before.json` and `clock-after.json` retain the original management exchanges. Post-run samples only audit clock stability. The launcher returns a nonzero status for incomplete coverage or disjoint before/after offset intervals. The launcher prints the first rejected round with per-sink status and timestamps. Results collected by that point remain available.

## Read the shadow result

`read_shadow.py` is an optional offline DISCO consumer. It picks the largest predicted delay and subtracts each sink's delay from it. It writes the recommendation for every version to `shadow-holds.csv` and prints reference counts and median holds. The measurement worker has no dependency on this consumer or a scheduler.

For branches already configured at 15, 30, and 50 ms, check whether sink-3 is consistently the reference and whether median recommended holds approach 35, 20, and 0 ms. Configured delays are never supplied to PICO. An unshaped allocation can yield different results. This experiment measures trusted-receiver feedback and does not test application arrival spread, anchor-based estimation, or live application of a plan.

## Test an observer before and after a delay

From the Ubuntu controller, run the following on the existing five-node allocation, with no other traffic experiment changing the router queues.

```bash
python3 -m unittest -v test_placement
python3 run_placement.py
```

The experiment uses 30 scored application updates per trial plus one warm-up. The source sends synthetic UDP updates to the router, which forwards one copy to each independent software observer. The observer forwards the application bytes over a private virtual link to an endpoint in a network namespace on the same physical sink host. The endpoint receives a normal update with a stream ID and sequence number and sends no timing reports. This arrangement models a managed network edge. It uses three physical sink hosts and emulates the last hop on each. It measures network delay from the router's user-space send to kernel reception. It does not exercise the DISCO dequeue hook.

The normal and inverted trials set the three initial router egress delays to 15/30/50 and 50/30/15 ms respectively. Within each order, the first trial records a baseline. The second adds 20 ms to sink-1's router egress queue. The third restores that queue to baseline and adds 20 ms only to the private link after the observer. The settings go only to the queue control processes. The runner requires passwordless sudo for queue and namespace setup. Its router guard records the initial delay-only queues and restores them on normal exit or controlled failure. Each sink guard removes its trial namespace and virtual link.

For each arriving update, PICO predicts from the preceding update's observer report before forwarding the current update. The router logs its forecast, decision time, per-copy send timestamp, observer timestamp and report availability in `forecasts.jsonl`. Only after the router finishes does the evaluator fetch endpoint arrival times. Calibration uses the management link before each trial. Scoring also uses after-trial clock samples and flags disjoint before/after intervals.

The results directory contains one folder per trial with raw reports, calibration and `scores.csv`. The top-level `summary.json` lists per-sink medians for predicted and endpoint delay, signed error and implied holds. Each delay order has its own baseline. The command prints the change seen by PICO and the change seen by the endpoint. Expect roughly +20/+20 ms before the observer and 0/+20 ms after it. The slowest branch should switch from sink-3 in the original order to sink-1 in the inverted order. These are expected outcomes to check against the collected data.

## Change the slowest sink during one run

```bash
python3 run_placement.py --hidden-switch
```

One warm-up update is followed by 30 baseline updates at 15/30/50 ms. The source then pauses while the controller adds 30 ms to sink-2's private link after the observer. Once the queue change is acknowledged, the source sends 30 further updates. The same PICO worker keeps its prediction history throughout. The sink clocks and receipts are used for scoring as in the placement trials. The terminal and `summary.json` show the slowest sink predicted and measured in each phase and the number of wrong choices. Inspect `scores.csv` for individual updates. Linux removes the private queue with the virtual link at cleanup.
