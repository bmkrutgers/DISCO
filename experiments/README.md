# DISCO experiments

Each topic folder contains its implementation and links to its tests and recorded runs. The [shared worker code](shared) handles remote jobs, file transfers and application-access scoring. The [project tests](../tests) run from the project root with `python -m unittest discover`.

Edit the Python source in the topic folder. Existing commands such as `python run_pico_scale.py --help` still work from the project root. You can also run a module directly from there, for example `python -m experiments.mechanisms.scale.run_pico_scale --help`.

| Folder | What are we testing? |
| --- | --- |
| [Sender and qdisc](components/sender/README.md) | Does the sender release grouped copies with the intended spacing? |
| [PICO and XDP](components/pico/README.md) | Can receiver ingress timestamps identify the slowest path and yield a usable hold for each receiver? |
| [Path changes and recovery](mechanisms/recovery/README.md) | How fast does DISCO recover after the slowest path changes? How do probe timing and cost affect recovery? |
| [Scale and traffic](mechanisms/scale/README.md) | What happens as the receiver count or competing traffic increases? |
| [SAGLU](comparisons/saglu/README.md) | How do application-ping balancing and forward-delay compensation behave on the same paths? |
| [CloudEx-style release](comparisons/cloudex/README.md) | How does sender compensation compare with timed release at receivers? |
| [GStreamer RTP](comparisons/gstreamer/README.md) | How much synchronization and completion delay do the default and calibrated jitter buffers provide? |

## Find a run and its code

Open the [run tracker](RUNS.md). Select a test to open its guide, a job ID for the controller logs, or a result for raw output. A source-hash link identifies the file versions recorded at launch. The [experiment history](../CHANGELOG.md) explains older runs and exclusions. Earlier runs launched outside the queue appear in the topic guides.

Refresh the tracker from the project root on Windows or the shared Ubuntu mount:

```sh
python experiments/track.py
```

For a live worker check, run `python experiment_control.py status`. Add a job ID to see the latest log lines for that request. Open existing source files through the topic links to edit the same files that the worker deploys.
