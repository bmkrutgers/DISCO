"""Regressions for loss accounting, completion, timing and RX persistence."""

import csv
import json
from pathlib import Path
import tempfile
import unittest
from argparse import Namespace
from unittest.mock import patch

import disco_udp
import mode2_metrics as metrics


def write_csv(path, fields, rows):
    with open(path, 'w', newline='') as stream:
        writer = csv.DictWriter(stream, fields)
        writer.writeheader()
        writer.writerows(rows)


class MetricsTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.manifest = self.root / 'run.manifest.csv'
        manifest_rows = []
        for message in range(1, 4):
            for receiver, hold in enumerate((35000, 20000, 0)):
                manifest_rows.append(dict(coflow_id=1, message_id=message,
                                          generated_ns=message * 100_000_000,
                                          receiver=receiver, packet_count=2,
                                          reference_receiver=2, planned_hold_us=hold))
        write_csv(self.manifest, disco_udp.MANIFEST_FIELDS, manifest_rows)
        self.clients = []
        for receiver, hold in enumerate((35000, 20000, 0)):
            path = self.root / f'client{receiver}.csv'
            self.clients.append(path)
            arrivals = []
            for message in (1, 2):
                for index in (0, 1):
                    arrival = message * 100_000_000 + 50_000_000 + receiver * 1_000_000 + index * 1000
                    arrivals.append(dict(coflow_id=1, message_id=message, receiver=receiver,
                                         packet_index=index, planned_hold_us=hold,
                                         client_rx_ns=arrival, timestamp_source='kernel_rx'))
            # A late duplicate of the first packet must not move completion.
            arrivals.append(dict(arrivals[0], client_rx_ns=190_000_000))
            write_csv(path, tuple(arrivals[0]), arrivals)
            path.with_suffix('.capture.json').write_text(json.dumps(dict(
                receiver=receiver, status='closed', capture_start_ns=1,
                capture_end_ns=500_000_000, timestamp_source='kernel_rx')))
        self.messages = metrics.read_manifest(self.manifest)

    def load(self, end=None):
        return metrics.read_captures(self.clients, self.messages, end, 0)

    def test_whole_update_loss_and_duplicate_completion(self):
        arrivals, end, sources, duplicates = self.load()
        summary, rows, _ = metrics.score(self.messages, arrivals, {}, False, end, 0, sources, duplicates)
        self.assertEqual(summary['generated_messages'], 3)
        self.assertEqual(summary['complete_messages'], 2)
        self.assertEqual(summary['complete_delivery_ratio'], 2 / 3)
        self.assertEqual(summary['dws_ns']['p99'], 2_000_000)
        self.assertEqual(summary['oml_ns']['p99'], 52_001_000)
        self.assertEqual(summary['duplicate_rx_records'], 3)
        self.assertIsNone(rows[2]['oml_ns'])
        self.assertEqual(summary['first_packet_dequeue_lateness_ns']['samples'], 0)
        self.assertIsNone(summary['first_packet_dequeue_lateness_ns']['p50'])

    def test_observation_cutoff_and_capture_coverage(self):
        arrivals, end, sources, duplicates = self.load(350_000_000)
        # Remove just the last required packet from a receiver in message 2.
        del arrivals[1, 2, 0, 1]
        summary, _, _ = metrics.score(self.messages, arrivals, {}, False, end, 0, sources, duplicates)
        self.assertEqual(summary['complete_messages'], 1)
        meta = self.clients[0].with_suffix('.capture.json')
        content = json.loads(meta.read_text())
        content['capture_start_ns'] = 101_000_000
        meta.write_text(json.dumps(content))
        with self.assertRaisesRegex(ValueError, 'do not cover'):
            self.load()

    def test_trace_missing_invalid_early_and_reference_slip(self):
        events = {}
        for message in (1, 2):
            anchor = message * 100_000_000 + 8_000_000
            for receiver, hold in enumerate((35000, 20000, 0)):
                eligible = anchor + hold * 1000
                events[1, message, receiver, 0] = dict(
                    coflow=1, message=message, receiver=receiver, index=0, hold_us=hold,
                    ready_ns=message * 100_000_000, ref_eligible_ns=anchor - 7_000_000,
                    ref_dequeue_ns=anchor, eligible_ns=eligible, dequeue_ns=eligible + 3000)
            # Reference selection equals the anchor, so its own lateness is zero.
            events[1, message, 2, 0]['dequeue_ns'] = anchor
        events[1, 2, 0, 0]['eligible_ns'] += 1  # Wrong appointment must be visible.
        events[1, 2, 1, 0]['dequeue_ns'] -= 4000  # Valid appointment, early service.
        arrivals, end, sources, duplicates = self.load()
        summary, _, groups = metrics.score(self.messages, arrivals, events, True, end, 0, sources, duplicates)
        self.assertEqual(summary['first_packet_dequeue_lateness_ns']['samples'], 5)
        self.assertEqual(summary['reference_start_slip_ns']['p50'], 7_000_000)
        self.assertEqual(summary['missing_trace_groups'], 3)
        self.assertEqual(summary['invalid_trace_groups'], 1)
        self.assertEqual(summary['early_dequeue_groups'], 1)
        self.assertIn('invalid_appointment', [row['trace_status'] for row in groups])

    def test_empty_arrivals_never_report_perfect_alignment(self):
        for path in self.clients:
            lines = path.read_text().splitlines()
            path.write_text(lines[0] + '\n')
        arrivals, end, sources, duplicates = self.load()
        summary, _, _ = metrics.score(self.messages, arrivals, {}, False, end, 0, sources, duplicates)
        self.assertEqual(summary['complete_delivery_ratio'], 0)
        self.assertIsNone(summary['dws_ns']['p99'])
        self.assertIsNone(summary['oml_ns']['p99'])

    def test_local_rx_survives_idle_timeout_and_receipt_send_failure(self):
        class LegacySocketTimeout(OSError):
            pass

        path = self.root / 'failed-feedback.csv'
        payload = disco_udp.DATA.pack(disco_udp.DATA_MAGIC, 1, 1, 35000, 0, 2, 0, 3, 2, 1) + bytes(64)
        with patch.object(disco_udp.socket, 'socket') as factory, \
                patch.object(disco_udp.socket, 'timeout', LegacySocketTimeout), \
                patch.object(disco_udp, 'receive_packet', side_effect=[
                    LegacySocketTimeout('timed out'),
                    (payload, ('127.0.0.1', 12345), 150_000_000),
                    LegacySocketTimeout('timed out'), KeyboardInterrupt()]):
            sock = factory.return_value.__enter__.return_value
            sock.sendto.side_effect = OSError('feedback lost')
            disco_udp.client(Namespace(receiver=0, bind='127.0.0.2', output=path, duration_s=None))
        with open(path) as stream:
            self.assertEqual(len(list(csv.DictReader(stream))), 1)
        meta = json.loads(path.with_suffix('.capture.json').read_text())
        self.assertEqual(meta['receipt_send_errors'], 1)
        self.assertEqual(meta['status'], 'closed')


if __name__ == '__main__':
    unittest.main()
