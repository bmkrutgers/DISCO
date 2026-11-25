# DISCO smoke test from an Ubuntu VM

## Compare zero holds with compensation

After the timing test passes, run `python3 timing.py --paired`. This runs three pairs on the same five nodes. Both conditions use the DISCO qdisc, the same reference sink, clock calibration, tracing, traffic, and path delays. The control sets every packet's requested hold to zero. The compensated condition uses the difference between the longest path and each sink's path. For 15/30/50 ms paths, the holds are 35/20/0 ms. Each pair alternates which condition goes first. The launcher checks every traced hold and writes one row per completed pair to `results/*-paired-*/paired-summary.csv`. The reported reduction is zero-hold p95 arrival spread minus compensated p95 arrival spread. Each percentage uses that pair's zero-hold p95 as its denominator.

## Measure dequeue and arrival times after a successful smoke test

From the Ubuntu controller, run `python3 timing.py` on the same idle allocation. It reuses the installed binaries and the five hosts in `run.py`. The default forward delays are 15, 30 and 50 ms. Use `--delays-ms S1 S2 S3` for a different set.

The router briefly swaps the DISCO leaf on `disco0` to reload the existing module with dequeue tracing enabled. Its other module options are preserved. The experiment should be idle during both queue switches. The launcher restores the original trace setting and leaf after the run. Kernel logging adds overhead, so these results describe the instrumented run. The router timestamps are taken at qdisc dequeue, before NIC transmission.

In the new results folder, `dequeues.csv` matches each packet to its reference release and scheduled time. `timing-summary.json` reports the first packet's actual release offset from the reference for each sink and lateness for all packets. A verified trace requires a matching packet identity, the planned hold, the correct reference and release at or after eligibility. Lateness is reported in microseconds. There is no lateness pass threshold.

Each sink also makes 24 four-timestamp exchanges with the source on the Emulab management network before traffic and again afterward. All samples are in `clocks-before.json` and `clocks-after.json`. The shortest round-trip sample in each phase gives an interval for the source clock minus the sink clock. The analysis interpolates the two interval endpoints over the run. In `arrival-spread.csv`, each row compares the three copies of the same update and packet index. The estimated spread and its low/high values assume the clock offsets vary linearly between samples without clock steps. If any sink lacks a usable calibration, the report gives only the raw timestamp spread. Use `python3 timing.py --analyze results/RUN_FOLDER` to regenerate the summaries offline.

Run these commands on the Ubuntu VM you use to SSH into Emulab. The VM needs Python 3.8+, the OpenSSH client and access to your registered Emulab SSH key. The account on each experiment node needs passwordless sudo. For a key outside the default SSH paths, set `export DISCO_SSH_KEY="$HOME/.ssh/your_emulab_key"`. A passphrase-protected key can be loaded with `ssh-add`.

```bash
python3 run.py all
```

The launcher checks the five SSH logins and experiment addresses, uploads each node's files, builds the DISCO kernel module on router-2, configures forwarding and three path delays, starts all receivers, and sends 80 updates. The VM controls the experiment over SSH. All test packets originate on the Emulab source.

| Role | SSH host and port | Experiment address |
|---|---|---|
| router-2 | pc554.emulab.net, 28642 | 10.237.0.2 and 10.237.{1,2,3}.1 |
| source | pc427.emulab.net, 22 | 10.237.0.1 |
| sink-1 | pc506.emulab.net, 22 | 10.237.1.2 |
| sink-2 | pc434.emulab.net, 22 | 10.237.2.2 |
| sink-3 | pc417.emulab.net, 22 | 10.237.3.2 |

The uploader uses `/local/disco` on each node. On the router, setup uses apt and requires headers for the running kernel, support for loading the module, IFB, HTB and netem. If the build or setup fails, the launcher reports the failing node and saves its output in the local results directory. On endpoints the launcher installs the Python program and configures experiment routes. The source and sinks need Python 3.8+.

## Repeat a test

```bash
python3 run.py smoke --delays-ms 15 45 50
```

The three numbers set router egress delays for sinks 1, 2 and 3 in milliseconds. Each run also passes the same nominal values to the sender as fixed path estimates. The pilot uses no live PICO feedback. Defaults are 15, 30 and 50 ms. Run one smoke test at a time on an allocation. Use `check` to check access and IPs or `deploy` to install without starting traffic. Update the hostnames and ports at the top of `run.py` for a new allocation.

## Read the result

`PASS` requires 240 distinct packets captured at each sink, 240 matching receipts per sink at the source, clean receiver shutdown with zero receipt-send errors, and an increase of at least 720 packets on the router's DISCO qdisc. Receivers close automatically after 35 seconds. The local `results/` folder contains the source receipt report and manifest, three sink captures with metadata, applied delay settings, and the router counters before and after sending. This checks forwarding and receipt delivery. Measuring cross-sink arrival skew also requires synchronized clocks and measured clock error.
