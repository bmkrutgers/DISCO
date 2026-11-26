# DISCO with three UDP clients on enp0s3

Open the [experiment folders](experiments/README.md) to find the code and results by research question. The [run tracker](experiments/RUNS.md) connects individual queue requests to their settings, recorded status and output.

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

### GStreamer RTP baseline

From the project directory, run a two-sink check or the full matched comparison.

```powershell
python experiment_control.py gstreamer --smoke --install
python experiment_control.py gstreamer --updates 2000 --repeats 3
```

Use `gstreamer --preflight-only --install` to install missing Ubuntu packages on the source and all 16 sinks. The smoke run checks only sink-1 and sink-16. Use `experiment_control.py status <id>` to follow either run.

After the full comparison finishes, run `python analyze_gstreamer.py results/live-<id>`. It verifies the planned offer times, traffic seeds, buffer settings and path changes. It writes `gstreamer-repeats.csv` and `gstreamer-summary.csv` in the campaign folder. The summary includes every scored offer. It also counts offers created in the first 500 ms after each confirmed path change.

The sender timestamps each update at creation, uses stock `rtpgstpay` to encode it, and fans the RTP stream out over UDP. Each receiver uses stock `rtpjitterbuffer` with RFC 7273 clock synchronization, `rtpgstdepay`, and a clock-synchronized `fakesink`. The harness supplies the common NTP reference and direct 90 kHz clock mapping through GStreamer caps. It records the render callback in place of application processing. Source and receiver reference timestamps are saved to check that GStreamer reconstructs the sender's presentation time. Separate management-network clock exchanges bound the callback timestamps for scoring with the same routine as DISCO. An update counts as confirmed only when its upper timing bounds meet the target at every sink.

The full run measures GStreamer's shipped jitter-buffer default and a calibrated setting. Calibration tests 0 to 40 ms in 5 ms increments on the same independent application and TCP seeds. It maximizes confirmed 5 ms sync with a 40 ms deadline, breaks ties by the 2 ms joint count, then by smaller buffer size. The selected value is written to `calibration.json` before the scored repeats. GStreamer receives no DISCO hold table or future path schedule. Its sink also has its own processing deadline, so a 20 ms jitter buffer does not guarantee a 20 ms callback.

Each scored repeat includes D, stock-default GStreamer and calibrated GStreamer. They use the same irregular offer times, 1,000 warmup offers, TCP seed and delay changes. The source application payload is the same size across arms. RTP adds its own headers. The arm order rotates between repeats. The file `comparison.csv` reports counts over all offered updates. The `sync1`, `sync2` and `sync5` columns count synchronization alone. The `joint1`, `joint2` and `joint5` columns also require completion within 40 ms. The `achieved_tcp_mbps` column measures TCP bytes in complete sampling windows between the first and last scored callbacks on sink-1. Per-arm `application-access.csv` contains the measured first-to-last callback gap and creation-to-last-callback time bounds.

Use `python experiment_control.py submit --profile two-probe --scheduled-probes` to compare scheduled DISCO probes with CloudEx-style release. DISCO schedules two 28-byte UDP probes per sink per update, 10 ms apart. Each probe targets a future update and carries its coflow and message ID. The sender advances the send time by the sink's estimated round-trip time and allows another 65 ms for the closing clock sample. The qdisc prioritizes each arriving probe independently. The per-update CSV records kernel dequeue coverage, replies, table publication and the measured table used at send time. The live delay estimator timestamps submission to the socket. The separate kernel trace measures the additional time to dequeue.

Use `python experiment_control.py submit --compare-burst-sizes --repeats 2` to compare 20-byte and 28-byte UDP requests. Both DISCO arms use two priority rounds per burst and a 28-byte timestamped XDP reply. A compact request carries the 16-byte session ID and the 4-byte probe sequence. The sink adds the 8-byte timestamp to the reply. The sender uses the original burst timing, with per-update probes and weighted recovery disabled. The second repeat reverses the order. `burst-size-access.csv` reports synchronization and deadline counts for every offered update.

Use `python experiment_control.py submit --compare-burst-rounds --repeats 2` to compare two, three and four rounds per burst. Every round sends one 20-byte request per sink. The within-burst spacing is 10 ms. Each repeat rotates the run order and uses a common TCP traffic seed across its three runs. `burst-rounds-access.csv` reports callback and socket timing for all offered updates.

Use `python experiment_control.py submit --compare-app-intervals --repeats 2` to keep two compact priority rounds and vary the application interval across 20, 40 and 80 ms. The default measures 40 seconds at each rate, after 40 seconds of warmup. `app-interval-access.csv` scores every offer at fixed thresholds. For this seven-change workload, `python analyze_app_intervals.py CAMPAIGN` also measures skip streaks, old-reference sends, and the first 500 ms after each change.

Use `python experiment_control.py submit --paired-recovery --repeats 2` for scheduled probes with weighted recovery versus ordinary two-round bursts. Both use 20-byte requests and 28-byte XDP replies. The application perturbs each interior update time independently by up to 45% of its nominal period. The first and last times are fixed so both arms get the same number of offers over the same interval. The control has a fixed 40 ms period. Jittered traces have nominal periods of 20, 40 and 80 ms. The probe calendar knows the nominal period and phase start. It adjusts future target times with a moving average of previously observed offer-time errors. Application random draws occur in the offer generator. The compact request carries the session and sequence. Sender records link that sequence to the intended update. Use `python analyze_paired_recovery.py CAMPAIGN` to check matching traces and score recovery after each switch.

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

The two-probe comparison starts the CloudEx-style outbound controller at the
project's fixed 12 ms release delay. The other live profiles use 12 ms for a
15 ms completion budget and 20 ms otherwise. The controller adjusts the delay
from receiver feedback. The configured network delays and future path changes
are inputs to the testbed only and do not determine the release delay.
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
python3 -m unittest -v tests.test_metrics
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

### Irregular application updates with an equal probe budget

Run `python experiment_control.py submit --equal-probe-budget --repeats 2`
from the shared project directory. The worker runs four DISCO configurations
on the same application trace and cross-traffic seed within each repeat.
The application sends updates at irregular intervals averaging 40 ms. The
prober uses the nominal cadence. Each configuration sends two 20-byte UDP
probe requests per sink per target update, spaced 10 ms apart.

| Configuration | Probe send times | Weighted recovery |
| --- | --- | --- |
| A | Common to all sinks | Off |
| B | Common to all sinks | On |
| C | Based on each sink's estimated RTT | Off |
| D | Based on each sink's estimated RTT | On |

The common send time uses the mean of the capped RTT estimates. This keeps
the planned average lead equal for a given set of estimates. All four use
the same probe priority and scheduler. To score a completed campaign, run
`python analyze_paired_recovery.py results/<campaign>`. The summary counts
every offered update. An update passes when all receivers finish within
40 ms and their callback times are confirmed to be within 5 ms of each other.

For the wider delay spread, add `--path-skew-ms 25` to the submit command.
This adds 25 ms to sink-16 for the full campaign and toggles sink-1 between
0 and 35 ms every five seconds. The default uses 10 ms and 0/20 ms.
Compare completed campaigns with
`python compare_equal_budget_delays.py ORIGINAL WIDER OUTPUT.csv`.
The report verifies matching traces, TCP seeds and probe counts. For each
steady phase it reports the measured fastest-to-slowest forward delay spread,
the slowest forward delay and the application scores. It excludes the switch
bracket and its first 500 ms from the steady measurements. The main scores in
`equal-budget-summary.csv` include those updates.

Scheduled probes publish checked reports in sequence. Each complete pair can
publish once its replies and closing clock samples are available. At app send
time, DISCO looks up the table for the coflow and message, then uses the
latest table if the matching entry is unavailable. A change of reference,
an unresolved report or a withdrawal clears retained entries. The sender
checks expiry at selection and the qdisc checks it at installation.

Weighted recovery records the age of the oldest probe behind its latest
forecast in `evidence_age_ns`. A weighted plan expires by its source table's
original expiry. The manifest identifies zero-hold sends made after a skip
when evidence expired, no history existed or the evidence expired during
installation. Compare two completed runs with
`python compare_target_tables.py ORIGINAL REVISED OUTPUT.csv` to inspect
table matches, weighted sends, zero-hold sends and callback results.

In the equal-budget comparison, the Linux sender now submits all copies of
an admitted update through `sendmmsg`. The manifest records the number of
calls. A short send resubmits only the remaining copies. The qdisc still
checks that all copies are present before releasing the reference packet.

A withdrawal invalidates the old weighted forecast in the continuous recovery
path. PICO can use the two adjacent probe rounds that triggered it while the
closing clock check is pending. Both rounds must cover every sink and their
opening-clock delay bounds must identify the same new slowest sink. The
sender averages the two midpoint estimates for each path and rounds the
resulting holds to the qdisc bucket. The plan carries the original probe age
limit. If the evidence is incomplete or ambiguous, the post-skip sender can
use explicitly recorded zero holds. Run `python audit_batched_recovery.py
CAMPAIGN` to verify the provisional choices against the replies available at
each decision, inspect kernel holds, and count actual batch submissions.

## Compare DISCO with the application-ping SAGLU emulation

Run `python experiment_control.py saglu --updates 300 --repeats 3` to submit
the two-receiver comparison to the Ubuntu worker. Monitor it with
`python experiment_control.py status JOB_ID`. The run uses sink-1 (A) and
sink-16 (B) on the Emulab testbed. Both receive the same updates. The router
adds the following one-way delays, in milliseconds.

| Condition | A forward / return | B forward / return | Expected RTTs |
|---|---|---|---|
| Symmetric control | 10 / 10 | 30 / 30 | 20 and 60 |
| Asymmetric | 10 / 30 | 30 / 10 | 40 and 40 |

Both methods use the same application updates and seeded schedule. Only DISCO
loads its sender module and the PICO receiver XDP programs. The SAGLU paper
polled a game server for player pings and configured FreeBSD dummynet. Its
evaluation used a 5-second adaptation interval and a 600 ms eligibility limit.
See [Zander, Leeder and Armitage, section 4 and section 6.2.3](https://doi.org/10.1145/1178477.1178493).

Our Linux emulation polls a UDP server's player table. The server averages up
to 16 recent update-to-ACK times per player using its own monotonic clock.
The controller excludes pings at or above 600 ms. To replace an absolute
queue delay, it removes the known artificial hold from each RTT sample and
sets the faster player's delay to the gap from the largest eligible path RTT.
The 16-sample window, this accounting rule, and placing the entire added
delay on outbound UDP traffic are implementation choices. Stock Linux
prio/netem applies the per-player delays. Management-clock exchanges serve
only the offline first-read scoring. Player RTTs include the installed delay.

Each method gets 100 warmup updates. The measured updates use a nominal
40 ms interval with jitter. The experiment uses fixed path delays within each
condition and no added cross traffic. It records both applications' first
socket reads. A joint success requires the upper clock bounds on their
separation and on time from update creation to the last read to meet the
specified limits. Every measured offer counts in the denominator.

The worker writes per-repeat counts and measured path delays to
`results/live-JOB_ID/comparison.csv`. After completion, run
`python analyze_saglu.py results/live-JOB_ID` to check the RTT decisions
against the recorded application pings and netem packet counts and write `pooled.csv`.
The RTT columns in `comparison.csv` use the path estimate after removing the
installed hold for the SAGLU arm. The application RTT columns in `pooled.csv`
give the full measured RTT. Older runs containing `rtt-gap` or `half-rtt-gap`
are XDP-based RTT controls and should be cited only as such.

### Stress tests and receiver scaling

`python experiment_control.py saglu --case forward-inversion --updates 300 --repeats 3`
runs both methods for the selected condition. The 19 condition names and their
configured forward and return delays are in `saglu_matrix.py`. Waveform cases
use one-second steps. Inversion cases switch at three and six seconds. Keep
enough measured updates to cover the last change.

Each method gets its own router queues, receiver captures, application receipts
and sender measurements. Return paths with identical trajectories share a
router queue. The two TCP stress cases use competing PSSS TCP traffic and a
100 Mb/s netem rate limit on the affected forward branch. Compare achieved
throughput during the measured offers. Random netem loss and jitter produce
independent realizations across runs. The seed pairs the application schedule
and, where used, the competing workload.

Pass a directory containing a `jobs.json` mapping from case names to queue IDs
to `python plot_saglu_suite.py DIRECTORY`. Add `--follow` to regenerate figures
and tables as jobs finish. The report includes verified arms, a row per paired
repeat in `repeats.csv` for each method, and curves for confirmed first reads,
deadlines, recovery, scale and load.
