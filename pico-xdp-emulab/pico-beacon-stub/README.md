# PICO beacon feedback stub

## Live path inversion on Emulab

From pico-beacon-stub on the Ubuntu controller, run `python3 -u run_pico.py --inversion`.
The default inventory targets the old three-sink allocation. For a replacement allocation,
pass its verified inventory with `--inventory FILE`. Use `--install` on newly provisioned sinks.

After burst five the router checks for a fresh sink-3 reference and changes the existing
sink-1 forward netem delay from 15 to 65 ms. Sink-2 and sink-3 keep their settings.
The worker checks the dedicated egress interface and the existing delay-only netem
configuration before changing it. It reads the setting back and restores and checks
the original queue when the run exits. The predictor receives its normal XDP inputs.

On success, run.json contains switch.burst (one-based), switch.hold_ms, the lower and
upper switch latency bounds in milliseconds, and restoration_verified. Both bounds
use the router monotonic clock and bracket the change command and atomic publication.
A switch requires a fresh sink-1 reference and updated holds based on probes sent
after the change. Observations retain every later forecast so persistence can be inspected.
These latencies describe a step made between bursts. They measure recommended holds.

## Three-sink NTP experiment

Run `python3 run_pico.py --install` from this directory on the Ubuntu controller for the first deployment. Later runs can omit `--install`. The default inventory is `../pico-standalone/emulab.json`. It selects the VM router on port 28642 and all three sinks. The source is idle during probing. Use `--inventory PATH` to select another inventory with the same layout. Each sink needs passwordless sudo, matching Linux kernel headers, BCC and libbpf with XDP link support. The launcher checks the hostname, experiment IPs and selected ntpd peer on each participating host before attaching the stubs.

The defaults are ten bursts of 100 beacons at 100 Hz per sink. Each burst gets fresh four-timestamp management-path calibrations before and after its data-path probes. The interval calculation assumes each sink's clock offset stays within the envelope of the two calibrations throughout the burst. A failed calibration, disjoint endpoint intervals, and missing echoes leave the affected measurements unusable. The report retains raw exchanges and every attempted probe.

After each burst the router uses its final round's calibrated observations to predict the next burst by persistence. Every sink must have a usable sample from the same round within `--max-age-ms` (default 1000). PICO publishes a versioned delay vector and pairwise orderings. An overlapping pair has no established order. A uniquely separated slowest sink gives a reference and per-sink hold suggestions in nanoseconds. Clock intervals describe the observations underlying the forecast. Path changes after publication can exceed them.

On the router the service prints its feed location under `~/pico-runs/SESSION/latest.json` through the launcher. Read the file on the router and use the vector only for status `ready`, the expected session, and a router monotonic time before expiry. The file is replaced atomically. A missing or stale round revokes the previous vector. On normal exit the status is `stopped`. Consumers must check expiry even if the writer stops unexpectedly. Applying the suggested holds is a separate scheduler operation.

The controller saves inventory and NTP evidence in `run.json`, burst measurements and prediction scores in `observations.jsonl`, and published vectors in `delays.jsonl`. A prediction is scored only against later beacons sent during its lifetime. MAE uses the measured midpoint. The baseline freezes the first published delay vector and is scored on the same rows. Coverage counts identify omitted observations. Exit status 2 means partial measurement coverage or a suppressed publication.

For optional application reports about the **same beacon and timestamp boundaries**, run `python3 audit_claims.py RUN claims.jsonl`. Each JSON line contains `session`, `sink`, `seq`, and integer `claimed_forward_ns`. The audit compares claims against the trusted delay interval and reports contradictions, duplicates, invalid input and unverifiable claims. The predictor has no application-report input. An inconsistency alone does not establish intent.

Run the portable suite with `python3 -m unittest discover -v`. On a Linux test machine with iproute2, ping, BCC, compatible libbpf and matching kernel headers, run `sudo /usr/bin/python3 verify_netns.py`. It creates private namespaces, runs three real XDP stubs, and checks normal/inverted path delays, a forward step, a reverse-only change, complete loss on one branch and recovery. Test queues exist only in those namespaces. Per-phase JSON and stub logs are saved under `results/`.

## Earlier two-sink smoke runner

The first experiment measures forward delay from router-2 to the Linux ingress hook on each sink. It uses sink-1 and sink-2 in the single-cluster PICO topology. Each sink runs a managed eBPF stub. The sink application does not participate. The six anchor nodes are idle in this experiment.

## Run from the Ubuntu controller VM

Download the **allocation manifest** from the running experiment. Save it as manifest.xml next to this package. It contains the allocated SSH hostnames and the VM port for router-2. Use the same SSH account and key as for the DISCO smoke test.

```bash
unzip PICO-beacon-stub.zip
cd pico-beacon-stub
python3 -m unittest -v test_stub
python3 run_stub.py --manifest ../manifest.xml --user bmkiitm --install
```

The unit tests need a host C compiler (Ubuntu package `build-essential`). The last command installs Ubuntu 22.04 BCC and libbpf on the two sinks and adds matching kernel headers if absent. Later runs can omit `--install`. Set `PICO_SSH_KEY` if you use a nondefault SSH key. SSH must work in batch mode and both sinks must allow passwordless sudo. The router requires Python 3. The controller discovers each sink's experiment interface from its IP and streams the code over SSH.

The default sends 200 beacons to each sink at a target of 100 Hz per sink. Change the count or rate with `--rounds` and `--hz`. The sender records actual send times. The runner uses generic XDP for the first test. Use `--mode native` to request driver XDP on supported NICs. The result records the mode. Closing the stub releases its kernel link.

## Local Linux test with a known change

On an Ubuntu 22.04 VM that supports eBPF, install the local dependencies once:

```bash
sudo apt-get update
sudo apt-get install python3-bpfcc libbpf0 iproute2 build-essential linux-headers-$(uname -r)
sudo /usr/bin/python3 smoke_netns.py
```

This creates two temporary network namespaces and separate data and calibration links. It sends 40 beacons with the default path and then 40 after adding 20 ms on the forward data path. It checks that all replies have usable clock bounds and that the measured median increases by 15–25 ms. It removes the namespaces after the run. The CloudLab smoke command uses the existing branch delays. It does not change any queues.

## What the stub returns

The request and reply each carry 28 UDP payload bytes: 16 bytes of session ID, a 4-byte sequence number, and an 8-byte timestamp slot. A request puts zero in the slot. At XDP entry the sink reads its monotonic clock. A matching request gets that timestamp, reversed addresses and ports, and a new UDP checksum. XDP transmits the reply directly. IPv4 traffic outside the configured router, sink, session and UDP port 49103 continues up the stack. The parser supports plain Ethernet and up to two VLAN tags. It passes IPv4 options and fragmented packets through.

The router records its monotonic time just before UDP send. This includes router socket and egress queuing time. The sink records software ingress time. Generic XDP runs later in the Linux receive path than native driver XDP. Neither mode provides a NIC hardware arrival timestamp.

## One-way delay and output

On the management path, the router runs 16 four-timestamp clock exchanges before and after the beacon train per sink. Each exchange bounds the offset of the sink clock relative to the router. The scorer uses the tightest exchange at each end and the envelope between them, assuming the offset stays within that envelope during the short run. Disjoint before/after intervals invalidate the run for that sink. No clock is stepped.

For each valid reply the router subtracts its send time and the estimated clock offset from the ingress timestamp. The time the reply gets back to the router caps the upper bound. The output includes a midpoint and both ends of the uncertainty interval. These are retrospective measurements after the second calibration. Prediction and DISCO scheduling are separate stages.

Each run writes `results/beacons-.../beacons.json` with raw TX, RX and reply times, clock samples, per-beacon bounds, missing replies, and the XDP mode. Check both the usable count and the interval widths before interpreting differences between sinks. The kernel and network administrator on each sink are trusted to run the supplied stub. A session ID matches replies to this run and provides no host attestation.

## Code to review

| File | Responsibility |
|---|---|
| ingress.c | Read the ingress clock and choose XDP_TX or XDP_PASS. |
| beacon.h | Match the beacon, write its timestamp, and construct the reply. |
| stub.py | Load the program on the sink and serve management clock exchanges. |
| router.py | Send beacons, correlate feedback and calculate forward-delay intervals. |
| run_stub.py | Start and stop both sink stubs and collect the router results. |
