# DISCO versus GStreamer RTP

The GStreamer receiver timestamps the render callback after its jitter buffer. The experiment tests the default buffer and a calibrated setting on matched offer traces. Read sync and completion together because adding buffer time affects both.

| What to inspect | Files |
| --- | --- |
| Run the comparison and select the calibrated buffer | [run_gstreamer.py](run_gstreamer.py) |
| Inspect the RTP pipeline and callback timestamp | [gstreamer_rtp.py](gstreamer_rtp.py) |
| Check trace matching and score repeats | [test_gstreamer.py](../../../tests/test_gstreamer.py), [analyze_gstreamer.py](analyze_gstreamer.py) |
| Inspect calibration, repeat scores and the deadline sweep | [gstreamer-full-calibration.json](../../../evaluation/gstreamer-full-calibration.json), [gstreamer-full-repeats.csv](../../../evaluation/gstreamer-full-repeats.csv), [gstreamer-full-summary.csv](../../../evaluation/gstreamer-full-summary.csv), [gstreamer-full-deadline-sweep.csv](../../../evaluation/gstreamer-full-deadline-sweep.csv) |

[Run tracker](../../RUNS.md) · [All experiments](../../README.md)
