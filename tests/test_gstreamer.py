import csv
import json
from pathlib import Path
import tempfile
import unittest

from run_gstreamer import callback_span_load, summarize


class GStreamerComparison(unittest.TestCase):
    def test_clock_bounds_deadline_and_missing_offers(self):
        # A tightly synchronized update may still arrive after the deadline.
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            with (folder/'application-access.csv').open('w', newline='') as stream:
                writer = csv.writer(stream)
                writer.writerow(('coflow_id', 'message_id', 'receivers', 'status', 'gap_high_ms', 'completion_high_ms'))
                for i, row in enumerate([
                    (16, 'bounded', 1, 220),
                    (16, 'bounded', 5, 40),
                    (16, 'bounded', 2, 40),
                    (16, 'unbounded', '', ''),
                    (15, 'missing', '', ''),
                ], 1):
                    writer.writerow((100, i, *row))
            result = summarize(folder, 16)
        self.assertEqual(result['offered'], 5)
        self.assertEqual(result['delivered_all'], 4)
        self.assertEqual(result['bounded'], 3)
        self.assertEqual([result[key] for key in ('sync1', 'sync2', 'sync5')], [1, 2, 3])
        self.assertEqual(result['deadline40'], 2)
        self.assertEqual(result['joint1'], 0)
        self.assertEqual(result['joint2'], 1)
        self.assertEqual(result['joint5'], 2)

    def test_matched_load_window_excludes_warmup_in_both_formats(self):
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            (folder/'client0.csv').write_text(
                'coflow_id,message_id,app_access_mono_ns\n7,1001,0\n7,1,1000\n7,2,3000\n')
            measured = {('7','1'), ('7','2')}
            samples = [[0,0], [1000,500], [2000,510], [3000,530], [4000,580]]
            rtp = folder/'tcp-samples.json'
            rtp.write_text(json.dumps({'samples': samples}))
            self.assertEqual(callback_span_load(folder, measured), 120)
            rtp.unlink()
            (folder/'cross-traffic.csv').write_text(
                'start_sink1_mono_ns,end_sink1_mono_ns,tcp_stream_bytes\n'
                '0,1000,500\n1000,2000,10\n2000,3000,20\n3000,4000,50\n')
            self.assertEqual(callback_span_load(folder, measured), 120)
