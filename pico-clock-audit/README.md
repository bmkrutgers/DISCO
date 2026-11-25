# PICO three-region clock audit

Start with the clock that timestamps each packet. The PICO router uses Linux monotonic time and the XDP stub uses the corresponding kernel clock. Each node has its own monotonic origin. This collector samples the local mapping to Unix time and gathers evidence about the external reference.

## Reserve the nodes

Upload this version of `profile.py` to CloudLab. The profile requests four bare-metal machines. The source and router share the Utah site. The router connects to sink-1 in Wisconsin and sink-2 in Clemson over two requested stitched Ethernet links. Allocation depends on inter-site stitching availability. The clock collector reaches the router and both sinks over management SSH. PICO beacons originate at the router.

After the experiment is Ready, run these commands on **source** to check both routed data paths. Binding the source address selects the experiment network. The route checks should show `via 10.237.0.2`, and both pings should receive replies.

```bash
ip route get 10.237.1.2 from 10.237.0.1
ip route get 10.237.2.2 from 10.237.0.1
ping -I 10.237.0.1 -c 3 10.237.1.2
ping -I 10.237.0.1 -c 3 10.237.2.2
```

Download the allocation manifest as `manifest.xml` next to the collector. On the Ubuntu controller run:

```bash
python3 clock_audit.py --manifest manifest.xml --user bmkiitm --seconds 180
```

The controller reads hostnames and ports from the manifest and checks that all three roles use distinct aggregates. Verify that the three actual aggregate locations match the requested regions. SSH uses your normal configuration and accepts the optional PICO_SSH_KEY environment variable. The three workers start concurrently. The collector requires Python 3.7+ on each Linux node and uses read-only queries without sudo. Missing daemons or access errors are recorded alongside the samples. The inventory and three node files are written under `results/clock-.../`. A completed collection means the files are available for analysis.

## Interpret the evidence

1. **Verify the timing chain at each site.** For a direct PPS input, identify the physical GNSS receiver, pulse edge, current receiver lock, and how the host resolves the UTC second. For PTP, identify the GNSS-backed grandmaster, its lock and clock identity, the active port, and how the host system clock is disciplined from the NIC clock. Save the site's timing or receiver logs for the same interval. A PPS device name or a PTP-capable NIC alone leaves provenance unverified. If the only reference is network NTP of unknown provenance, classify the run accordingly.
2. **Check the raw observations.** Each node JSON contains bracketed pairs of monotonic and system timestamps, LinuxPPS assert edges when exposed, and periodic chrony/linuxptp status. The PPS summary counts observed edges and reports the maximum absolute phase relative to the nearest system-clock second. Sequence gaps show missed observations and can also indicate a counter reset. A userspace read of the stored edge uses the kernel's timestamp. Whole-second errors, receiver/cable biases, and PPS source loss require separate evidence. Clock steps or loss of lock invalidate the affected interval. Use only the time span with evidence from all three nodes.
3. **Report per-path uncertainty.** Convert packet timestamps using their own host's bracketing mappings. Check mapping read widths, gaps, steps, and interpolation error. With independently justified absolute bounds for the router and each sink, add the two endpoint bounds for each path. An observed maximum in a short pilot is a sample statistic. Report uncovered periods and missing reference information explicitly. Running the collector alone does not change the beacon timestamp calculation.
