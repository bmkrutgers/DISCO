# DISCO with three UDP clients on enp0s3

Extract the package into `C:\CS-552-TA\DISCO`. Open the same folder from its
existing shared mount in Ubuntu. The kernel module is the plain `sch_fq.c`
fork from the Mode 2 prototype.

## Run experiments from the shared folder

Install the controller once in the Ubuntu VM, logged in as the user who runs the Emulab tests.

```bash
cd /media/sf_CS-552-TA/DISCO && bash install_experiment_worker.sh
```

In Windows PowerShell, register the same VM to start in the background at sign-in.

```powershell
powershell -NoProfile -ExecutionPolicy RemoteSigned -File C:\CS-552-TA\DISCO\install_vm_autostart.ps1
```

The installer identifies the VM by its project share. If several VMs share this directory, supply `-VMName` with the name of the Ubuntu controller. Windows must stay awake during a run. The guest user needs unattended SSH access to the allocation in `emulab-16.json`. The installer preserves a configured SSH key path in the guest user's home.

Codex can then use `python experiment_control.py submit` and `python experiment_control.py status` from this project. Submission defaults to a single two-probe DISCO versus CloudEx-style comparison with 1,000 updates per arm, a 15 ms deadline, five-second path changes and 100 Mbps cross traffic. See `submit --help` for the other profiles and settings.

The service runs one queued campaign at a time. Each request has a console log and status under `experiment-queue/<id>/`. The experiment writes its normal CSVs and campaign record under `results/live-<id>/`. If the guest restarts during a run, the service marks the request interrupted so its partial results can be inspected. To stop the worker, use `sudo systemctl stop disco-experiments.service` in Ubuntu.

## Live PICO + DISCO on Emulab

From the Ubuntu controller with SSH access to the current three-sink allocation, run:

```bash
cd /media/sf_CS-552-TA/DISCO
python3 -u run_pico_disco.py
```

The controller runs two arms in sequence. Both send the same 25 updates/s workload
with one data packet per receiver and run PICO at 100 probe rounds/s during each
burst. The first arm uses the ordinary FQ path in the DISCO module. The second
passes PICO's per-sink holds to the DISCO calendar. Each arm raises the sink-1
branch from 15 to 65 ms after burst five and verifies restoration. Use
`--arm disco` or `--arm fq` for a single arm. To test forecast expiry,
run `python3 -u run_pico_disco.py --short-bursts`. This collects 40 bursts
of 25 rounds, with the inversion after burst 20. Both configurations send 1,000
probe rounds per sink at 100 Hz within bursts and use the same 1-second
forecast age limit. Each burst includes its own clock calibration. The
`by_pico_status` breakdown reports bounded skew and sent counts within each phase.
Add `--early-withdrawal` to either configuration to watch incoming beacon
replies. If a held sink's estimated lower delay bound exceeds the current
reference's upper bound for two consecutive sequence numbers, new updates
use zero holds until the next full forecast. This provisional check assumes
the burst-opening clock calibration still holds. The detector uses only
replies received so far. The full forecast uses both clock calibrations.
Each withdrawal records the triggering sequences, the minimum gap between
the delay intervals and the time the sender withdrew the holds. The source
pauses probing during the controller's change command. Use the reported time
from acknowledgement when comparing runs in this mode.

For a live inversion with probing active during the change, run:

```bash
python3 -u run_pico_disco.py --short-bursts --early-withdrawal --continuous-change
```

In this mode the controller sends the change directly to router-2 after
receiving the midpoint baseline. The source continues its usual beacon bursts,
clock calibrations, forecasts and data sends throughout. A separate clock
exchange before and after the run maps the router's netem command interval
to source monotonic time. The scorer assumes the clock offset stayed within
the bracketing envelope and rejects disjoint calibrations. Each arm saves the
change interval, signed latency bounds for withdrawals and the new reference,
the number of sink-1 probe sends in the interval and the largest send gap
crossing it. A short change can occur between probes. A latency interval
spanning zero leaves the order of the two events uncertain. The
`change_command` phase now covers the mapped netem step.

Use `--inventory FILE`,
`--source IP` and `--gateway IP` for another allocation with the same topology.

The source host needs a compiler, make, matching Linux kernel headers and
permission to load the project module. The sinks use the same generic XDP
dependencies as the standalone PICO run. The controller uses the existing
inventory and SSH key settings. It builds the module on the source, attaches it
to the shared experiment egress, and removes it at the end. Router-2 must
already forward IPv4 and have the original three shaped branches.

The integrated probe sender and data sender share the source host's monotonic
clock. Each update snapshots one forecast for all three copies. Valid holds
are rounded to the nearest 1 ms qdisc bucket. During startup, expiry, ambiguous
reference selection or a hold exceeding the module limit, all three holds are
zero. The manifest records these decisions. The source keeps sending data while
the router changes the branch and PICO collects new observations.

Each arm writes `metrics.json` under the printed results directory. For each
send phase it reports complete updates and p50/p95/p99 arrival skew. The
bounded subset uses actual data-packet kernel RX timestamps, mapped to each
sink's monotonic clock and bracketed by PICO clock exchanges. The bounds assume
that the offset stays within the two bracketing calibration envelopes. Samples
without consistent bracketing clocks contribute only to the raw realtime
distribution. The change-command phase brackets the controller round trip
on the source clock. Its duration includes management latency. The DISCO
arm also checks each kernel dequeue against the transmitted hold and saves
`verified.csv`. A complete run indicates measurement and delivery checks
passed. Compare the arms' skew distributions to evaluate alignment.

## Adaptive probe comparison on the 16-receiver allocation

From the Ubuntu controller, the following compares adaptive PICO + DISCO,
fixed 40 ms PICO + DISCO, and adaptive CloudEx-style receiver release.

```bash
python3 -u run_pico_scale.py --compare-adaptive-probes --path-skew-ms 80 --application-interval-ms 40 --path-changes --step-interval-s 5 --updates 1000 --repeats 3
```

The stable condition uses the same command with `--path-changes` and
`--step-interval-s` omitted. The initial added delay is 80 ms at sink-16.
The changing condition switches sink-1 between 0 and 90 ms. Each arm targets
25 background beacons/s/receiver. Adaptive PICO reserves one slot per round, adjusts the
send time for the whole receiver group using the app period and measured
feedback latency. At a 40 ms application period and a 25 Hz
probe budget the planned per-path gap is at most 50 ms. After a missed sender
admission it uses a weighted forecast on the next offer and keeps doing so
until a measured plan has at least one interval of validity. With no observations
it sends with zero holds. Every send still requires a kernel plan ACK.
Management clock sampling runs in all arms.

In the two-probe comparison DISCO continuously submits one 28-byte UDP payload
per sink every 10 ms and publishes a report every two rounds. The session and
sequence identify the round. Each probe socket has a distinct local receiver
slot. The sender qdisc assembles the round, drains it ahead of eligible DISCO
data and FQ traffic, then resumes data scheduling. Incomplete rounds expire
while data continues. The XDP reply format stays the same. Source probe times
measure from submission of the last member. The kernel log records the first
and last dequeue of each round. In scale runs, `run.json` records the maximum
dequeue span and the count of attempted rounds missing a completion trace.

DISCO also submits one additional 28-byte beacon per sink when it creates
each application batch, before choosing the hold plan. The request carries
the application's coflow and message ID. The ongoing PICO rounds use their
own sequence numbers and a zero coflow. At a 40 ms update interval the paired
rounds add 25 beacons/s per sink to the background probe rate. The sender uses
available path evidence and continues without waiting for this batch's replies.

`batch-beacon-timing.csv` joins each outgoing data copy to its own beacon by
coflow, message ID and receiver. All scheduling deltas use the sender monotonic
clock. A positive `plan_start_minus_beacon_us` means the beacon dequeued before
userspace started choosing holds. `ready_minus_beacon_us` measures until the
kernel assembled and scheduled the data batch, and `app_minus_beacon_us`
measures until that receiver's data actually dequeued. The sink XDP timestamp
is recorded separately. Missing events have blank timing fields. The per-arm
`run.json` summarizes the measured batches, excluding warmup.

The CloudEx-style controller starts with skew + 10 ms of release headroom and
adapts it using late receipts. Its initial headroom uses the configured skew.
The default completion deadline is skew + 15 ms, shared by the three arms.

`measured-probe-budget.json` counts actual beacons in the measurement window.
`post-change-access.csv` counts outcomes for the first ten offers after each
acknowledged change, including skipped offers and clock uncertainty.
`access-comparison.csv` covers the full measurement window. The local
`python compare_adaptive_model.py --output PATH` experiment uses synthetic paths
and ideal clocks. Its CSV reports model outcomes separately.

In the plan-policy comparison the predictor returns per-receiver holds immediately.
Each usable probe contributes to the current delay estimate (7/8 new, 1/8 prior).
All observed reference-switch intervals contribute to the expected switch time
with weights 1, 2, 3, and so on. Earlier switches out of the current reference
also supply the expected next holds, weighted by switch order. Around an expected
switch the sender blends the current and next estimates using the flight time
and observed timing uncertainty, then rounds to 1 ms. The manifest records the
plan source and the time from update creation to decision in `plan_elapsed_ns`.
The barrier arm retains its configured wait.

## Run inside one Ubuntu VM

Use a new run directory for each mode. In terminal 1, start the three local
receiver namespaces and wait for `Three receivers ready`:

```bash
sudo python3 setup_receivers.py --output local-run-03/fq
```

In terminal 2, attach the qdisc and then send:

```bash
sudo python3 setup_qdisc.py --run local-run-03/fq --mode fq
sudo python3 run_sender.py --run local-run-03/fq
```

The sender requests capture closure after its feedback window, then writes
`local-run-03/fq/metrics.json`. The receiver terminal closes its captures and
cleans up the run's network and module. Repeat the same three steps with
`local-run-03/disco` and `--mode disco` for the compensated arm. Ctrl+C in the
receiver terminal stops the setup early. The runner supplies the virtual IPs,
and all four processes share the VM clock. It shapes the three receiver paths
at 15, 30 and 50 ms on router egress. DISCO runs on the sender's `tx0` veth.

## Add CAIDA TCP cross traffic

The local run can reuse the existing simulator in
`../Schedulers/Simulator/src/simulator`. The simulator TCP servers run in the
sender namespace. The requesting TCP client runs in the router namespace, so
the data replies leave through the sender's `tx0` along with the DISCO UDP
updates. A single HTB class rate-limits both workloads before the three UDP
paths split. The same FQ-derived leaf runs in both arms.

The run uses the simulator's existing `bin/client`, `bin/server`, and CAIDA
`flow_size_dist.txt`. If the binaries need a build, run
`make -C ../Schedulers/Simulator/src/simulator` in Ubuntu. Install `ethtool`
if it is missing. The shaped setup uses it to disable TCP segmentation and
generic segmentation offload on `tx0`.

In terminal 1, from the shared DISCO directory:

```bash
sudo python3 setup_receivers.py --output local-cross-01/fq
```

In terminal 2, after the receivers are ready:

```bash
sudo python3 setup_qdisc.py --run local-cross-01/fq --mode fq --link-mbps 100
sudo python3 run_sender.py --run local-cross-01/fq --updates 80 --cross-traffic
```

Repeat in a fresh `local-cross-01/disco` directory with `--mode disco` and
the same link rate, update count, and cross-traffic options. By default the
simulator uses seed 42 and issues back-to-back requests (`--cross-load-mbps 0`).
Use the same positive `--cross-load-mbps` in both arms for a paced load.
`--simulator-dir PATH` selects a different installation of this simulator.

`metrics.json` retains the DISCO metrics. `cross_traffic.json` reports TCP
payload throughput at the router over the UDP sender command window, including
the feedback drain. The runner warms up the existing simulator for two seconds
and checks that its TCP connections span the UDP run. The bounded pilot stops
the generator after the UDP window, so the simulator's end-of-workload
flow-completion-time reports are unavailable.

For an idle control at the same bottleneck rate, use fresh directories and
keep `--link-mbps 100` in the setup. Omit `--cross-traffic` from the sender
command.

## Run the pooled CDF experiment

The campaign runner collects three independent runs of 1,000 updates per
condition and waits for each run to close before starting the next. Set
`sim_build` to the path where you built CAIDA on the VM.

```bash
sudo python3 run_cdf_campaign.py --simulator-dir "$sim_build" --output local-cdf-01
```

To run the conditions manually, start the first receiver setup in terminal 1:

```bash
sudo python3 setup_receivers.py --output local-cdf-01/fq/r1
```

After the receivers are ready, run the shaper and sender in terminal 2. Set
`sim_build` to the path where you built CAIDA on the VM.

```bash
sudo python3 setup_qdisc.py --run local-cdf-01/fq/r1 --mode fq --link-mbps 100 &&
sudo python3 run_sender.py --run local-cdf-01/fq/r1 --updates 1000 \
  --cross-traffic --simulator-dir "$sim_build" --cross-seed 42
```

For each repeat, use these three conditions sequentially. The receiver
terminal exits at the end of each successful run.

| Directory for repeat 1 | Qdisc mode | Sender options |
| --- | --- | --- |
| `local-cdf-01/fq/r1` | `fq` | `--updates 1000 --cross-traffic --simulator-dir "$sim_build" --cross-seed 42` |
| `local-cdf-01/disco/r1` | `disco` | `--updates 1000 --cross-traffic --simulator-dir "$sim_build" --cross-seed 42` |
| `local-cdf-01/disco-idle/r1` | `disco` | `--updates 1000` |

Repeat with `r2` and `r3`, using seed 43 and 44 respectively for both loaded
conditions in that repeat. Apply `--link-mbps 100` in all three conditions.
The sender collects DISCO trace records while the run is active so the kernel
log does not have to retain the entire run.

`cross_tcp_windows.csv` records snapshots of the CAIDA socket counters taken
approximately every 100 ms. Each rate uses its actual monotonic interval. The
CDF includes full intervals between the first and last UDP update generations,
with intervals outside 80–120 ms and intervals spanning a realtime clock step
excluded. The CSV retains these rows with flags, and `cross_traffic.json`
reports the number used and the number rejected for timing. Its original
aggregate throughput continues to cover the full sender command window.

After all nine runs finish, use Python with Matplotlib:

```bash
python3 plot_pooled_cdfs.py \
  --fq local-cdf-01/fq/r{1,2,3} \
  --disco local-cdf-01/disco/r{1,2,3} \
  --idle local-cdf-01/disco-idle/r{1,2,3} \
  --output local-cdf-01/pooled-cdfs.png
```

The figure uses log-scaled timing axes for arrival gap and dequeue lateness.
It pools the idle dequeue observations across all three receivers and plots
one loaded DISCO curve per receiver. Delivery totals and medians are in the
figure caption.

## Run across receiver addresses reachable via enp0s3

Run one UDP client per distinct destination IPv4 address. The three addresses
must be reachable from the VM via `enp0s3`. They can be on separate hosts or
aliases on one external host. A client bound to an address local to the sender
VM would use the local route and skip the interface under test. Allow UDP
49002 inbound at each receiver and keep the clients running across both arms.
Receipts go back to the source address and port observed by the client.

## Start the three clients

Copy `disco_udp.py` to the clients if they do not share the project folder.
Replace `IP0`, `IP1`, and `IP2` with the receivers' actual addresses in these
commands. Use `python` in place of `python3` on Windows if needed.

```text
python3 disco_udp.py client --receiver 0 --bind IP0 --output client0.csv
python3 disco_udp.py client --receiver 1 --bind IP1 --output client1.csv
python3 disco_udp.py client --receiver 2 --bind IP2 --output client2.csv
```

## Build and run from the Ubuntu VM console

Use matching headers for `uname -r`, `make`, and `iproute2`. If the shared
mount cannot build kernel objects, copy the three build files to a native
Ubuntu build directory and point `insmod` at the resulting module there.
Keep source edits and experiment logs in the shared DISCO directory.

```bash
make
tc -s qdisc show dev enp0s3
sudo insmod ./sch_disco.ko disco_port=49002 disco_bucket_us=1000 disco_trace=1
sudo tc qdisc replace dev enp0s3 root disco
python3 disco_udp.py server --interface enp0s3 --source 10.0.2.15 \
  --clients IP0 IP1 IP2 --path-us 15000 30000 50000 --output disco-receipts.csv
sudo dmesg > disco-kernel.log
python3 disco_udp.py merge --receipts disco-receipts.csv \
  --kernel-log disco-kernel.log --output disco-packets.csv
```

The example path delays of 15, 30, and 50 ms produce holds of 35, 20, and
0 ms. Substitute measured forward path delays. The qdisc applies the holds
to groups of packets on `enp0s3`. The server sends all copies immediately for
each update and checks the route, qdisc, port and bucket settings before it
starts. The example delays do not shape the paths. Add controlled path delay
after the sender interface if needed for the experiment.

To compare with plain FQ on the same interface, detach `disco`, unload it,
reload with `disco_port=0`, then attach it again. Repeat the server command
with `--mode fq --output fq-receipts.csv`. Use the same client addresses,
packet counts and cadence. The FQ arm uses the receipt CSV directly.

```bash
sudo tc qdisc del dev enp0s3 root
sudo rmmod sch_disco
```

Those commands detach the experiment qdisc. If the VM previously had a custom
qdisc, restore its recorded configuration. Use a new output name for each run.

## Interpret each packet row

- The client echoes the packet identity and planned hold with its RX timestamp.
  The server measures feedback round-trip time locally and retains an expected
  row even when a receipt is missing.
- The merged CSV checks the assigned hold from the qdisc's eligibility time
  and the reference dequeue anchor, and records the actual dequeue offset
  and lateness. These kernel timestamps share one monotonic clock.
- Linux clients report software kernel RX timestamps. Windows clients record
  userspace RX timestamps and label them accordingly. Comparing RX timestamps
  across hosts requires validated clock synchronization. Feedback RTT alone
  cannot establish one-way path delay or physical transmit time.
- These receipts record each packet's outcome. The current experiment uses
  a fixed plan for the run and anchors it to qdisc dequeue.

## Measure the four initial parameters

The server now writes `disco-receipts.manifest.csv` next to its receipt report.
It records one generation timestamp for each complete update and all three
intended receivers before sending the first copy. `--manifest PATH` overrides
the default manifest name. Packet send timestamps remain in the receipt report.

Each client logs a received packet before returning its receipt. Feedback
failure therefore leaves the local reception record intact. Stop clients with
Ctrl+C after the run has drained, or supply `--duration-s SECONDS` when starting
them. A client also produces `client0.capture.json` (or the corresponding
receiver's name), recording capture start, end, timestamp source, and whether
the capture closed normally. Collect all three CSV files and their capture
JSON files into the shared project directory. These local logs determine
delivery completeness. Server receipts determine feedback availability.

Set `CLOCK_ERROR_US` to the validated maximum error of each host clock against
the common reference. For all processes on one physical host using its system
clock, use zero. Separate hosts need an independently established clock bound.
The scorer records a pairwise uncertainty of twice that per-host bound for
both arrival gap and overall multicast latency. Timestamps remain uncorrected.
If available, pass the measured equal-path floor separately with
`--measurement-floor-us VALUE`.

```bash
python3 mode2_metrics.py \
  --manifest disco-receipts.manifest.csv \
  --clients client0.csv client1.csv client2.csv \
  --kernel-log disco-kernel.log --interface enp0s3 \
  --clock-error-us "$CLOCK_ERROR_US" --output disco-metrics.json
```

| Parameter | Summary field | Definition |
| --- | --- | --- |
| Arrival gap, also called DWS | `dws_ns` | Latest minus earliest complete reception of the same update |
| Complete delivery ratio | `complete_delivery_ratio` | Updates received in full by all three receivers divided by generated updates |
| Overall multicast latency | `oml_ns` | Last complete reception minus the update's single generation timestamp |
| First-packet dequeue lateness | `first_packet_dequeue_lateness_ns` | First packet's dequeue time minus its receiver group's eligibility time |

The JSON includes sample counts and nearest-rank p50, p95, p99, and maximum
for the timing distributions. DWS and OML include only updates complete at
all intended receivers within the observation window. An empty timing sample
is represented as `null`, while incomplete messages remain in the delivery
ratio denominator. Duplicate arrivals use the earliest reception of each
packet. Reordered packets complete an update only after every required index
has arrived.

The default observation end is the earliest client capture end minus the
pairwise clock uncertainty. An explicit `--observation-end-ns VALUE` chooses
an earlier cutoff. The scorer checks that all captures cover generation and
observation times. Select a cutoff that includes the required drain period.
Receiver logs may contain earlier or later runs with different coflow IDs.
The scorer selects only the coflows named in this run's manifest.

The same command creates `disco-metrics.messages.csv` and
`disco-metrics.groups.csv` for inspection. The latter records the reference's
planned bucket start to dequeue slip separately from its actual eligibility
to dequeue lateness. This keeps injected reference delays visible. Missing or
inconsistent trace records are counted and labeled. Early dequeue values stay
negative so that scheduling violations remain visible.

For the plain FQ arm, use its generation manifest and the three local client
captures. Omit `--kernel-log`; dequeue lateness then has zero samples and null
percentiles. The prototype's ordinary FQ path does not emit DISCO appointments.

Run the measurement regressions with Python's standard library:

```bash
python3 -m unittest -v test_metrics.py
```

### PICO inversion phase sweep

From the Ubuntu controller in the shared DISCO directory, run:

```bash
python3 -u run_pico_disco.py --phase-sweep --repeats 3
```

Each replicate runs three separate inversions with both FQ and DISCO. Each
arm starts from the restored 15/30/50 ms delay profile. On router-2 a passive
listener on the source-facing interface triggers the 15 to 65 ms sink-1 step
when it sees the session's sink-1 probe in round 2, 10 or 19 of burst 21
(rounds numbered from one). PICO sends 25 rounds per burst and uses early
withdrawal. The router sends no change notification to the predictor.
Phase and arm order rotate across replicates.

The recorded router command bracket must fit entirely between the measured
probe sends delimiting the requested third. A boundary crossing or gap is
reported as a partial trial. Each arm records placement in `run.json`,
withdrawal timing and probe gaps in `metrics.json`, and the number of updates
that still selected the old reference after the step. Decisions inside the
uncertain change bracket have a separate count. The FQ sender always uses
zero holds even when its PICO observer selects a reference.

For this known inversion, recovery time runs from the router step to the
first fresh post-change publication with reference sink-1 and all holds
within 1 ms of [0, 35, 15] ms, provided every publication through the end
also qualifies. The 1 ms tolerance matches the DISCO bucket in this
experiment. The timing interval accounts for change and publication
uncertainty. This measures PICO publications. Application arrival skew and
the number of updates with clock bounds are reported separately.

To rebuild graphs for historical runs and future sweeps, run
`python3 plot_pico_recovery.py` in the project directory with Matplotlib
installed. Use `--results DIR --output DIR` to plot a single campaign.
The PDF, PNG figures and CSV tables default to `pico-recovery-figures/`.
