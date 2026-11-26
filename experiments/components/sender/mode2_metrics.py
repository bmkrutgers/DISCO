"""Score DISCO's four initial metrics from generation, RX and dequeue records.

Receiver capture metadata must cover the run. --clock-error-us declares each
host clock's maximum error against a common reference. It is a user supplied
measurement bound, not a synchronization operation. All times remain uncorrected.
"""

import argparse
import csv
import json
from pathlib import Path
import re


def csv_rows(path, required):
    with open(path, newline='', encoding='utf-8-sig') as stream:
        reader = csv.DictReader(stream)
        if not set(required).issubset(reader.fieldnames or ()):
            raise ValueError(f'{path} requires columns {", ".join(required)}')
        for row in reader:
            if any(not row[name] or not row[name].strip() for name in required):
                raise ValueError(f'{path} has an empty field on line {reader.line_num}')
            yield row


def distribution(values):
    ordered = sorted(values)
    count = len(ordered)
    result = {'samples': count}
    for p in (50, 95, 99):
        result[f'p{p}'] = ordered[(p * count + 99) // 100 - 1] if count else None
    result['max'] = ordered[-1] if count else None
    return result


def read_manifest(path):
    messages = {}
    required = ('coflow_id', 'message_id', 'generated_ns', 'receiver', 'packet_count',
                'reference_receiver', 'planned_hold_us')
    for row in csv_rows(path, required):
        data = {name: int(row[name]) for name in required}
        key = (data['coflow_id'], data['message_id'])
        receiver, count = data['receiver'], data['packet_count']
        if (min(key) < 0 or data['generated_ns'] <= 0 or receiver not in range(3) or
                not 1 <= count <= 64 or data['reference_receiver'] not in range(3) or
                not 0 <= data['planned_hold_us'] <= 500_000):
            raise ValueError(f'invalid manifest row for {key}')
        message = messages.setdefault(key, {'generated_ns': data['generated_ns'],
                                           'reference': data['reference_receiver'], 'receivers': {}})
        if (message['generated_ns'] != data['generated_ns'] or
                message['reference'] != data['reference_receiver'] or
                receiver in message['receivers']):
            raise ValueError(f'inconsistent or repeated manifest row for {key}, receiver {receiver}')
        message['receivers'][receiver] = {'count': count, 'hold_us': data['planned_hold_us']}
    if not messages:
        raise ValueError('empty generation manifest')
    for key, message in messages.items():
        if set(message['receivers']) != {0, 1, 2}:
            raise ValueError(f'manifest must identify all three intended receivers for {key}')
        if message['receivers'][message['reference']]['hold_us']:
            raise ValueError(f'reference receiver has nonzero hold for {key}')
    return messages


def read_captures(paths, messages, observation_end_ns, clock_error_ns):
    captures = {}
    for path in paths:
        metadata_path = Path(path).with_suffix('.capture.json')
        metadata = json.loads(metadata_path.read_text(encoding='utf-8'))
        receiver = metadata['receiver']
        if (type(receiver) is not int or receiver not in range(3) or receiver in captures or
                metadata.get('status') != 'closed' or
                type(metadata.get('capture_start_ns')) is not int or
                type(metadata.get('capture_end_ns')) is not int or
                metadata['capture_end_ns'] <= metadata['capture_start_ns']):
            raise ValueError(f'{metadata_path} must describe a closed, valid receiver capture')
        captures[receiver] = (path, metadata)
    if set(captures) != {0, 1, 2}:
        raise ValueError('provide one closed capture for each of receivers 0, 1 and 2')

    # Reserve the pairwise uncertainty at the start and end of the capture window.
    earliest_generation = min(m['generated_ns'] for m in messages.values())
    latest_generation = max(m['generated_ns'] for m in messages.values())
    safe_start = max(meta['capture_start_ns'] for _, meta in captures.values()) + 2 * clock_error_ns
    safe_end = min(meta['capture_end_ns'] for _, meta in captures.values()) - 2 * clock_error_ns
    end_ns = safe_end if observation_end_ns is None else observation_end_ns
    if earliest_generation < safe_start or end_ns > safe_end or end_ns <= latest_generation:
        raise ValueError('receiver captures do not cover generation and observation times '
                         'with the declared clock uncertainty')

    arrivals, sources, duplicates = {}, set(), 0
    coflows = {key[0] for key in messages}
    required = ('coflow_id', 'message_id', 'receiver', 'packet_index', 'planned_hold_us',
                'client_rx_ns', 'timestamp_source')
    for receiver, (path, metadata) in captures.items():
        for row in csv_rows(path, required):
            coflow, message_id, rec, index = (int(row[n]) for n in required[:4])
            if coflow not in coflows:
                continue  # A receiver may have stayed active across multiple arms.
            message = messages.get((coflow, message_id))
            if message is None or receiver != rec:
                raise ValueError(f'{path} has an unexpected message or receiver')
            expected = message['receivers'][rec]
            arrival = int(row['client_rx_ns'])
            source = row['timestamp_source']
            if (not 0 <= index < expected['count'] or
                    int(row['planned_hold_us']) != expected['hold_us'] or
                    source not in ('kernel_rx', 'userspace_rx') or
                    source != metadata['timestamp_source'] or
                    not metadata['capture_start_ns'] <= arrival <= metadata['capture_end_ns'] or
                    arrival < message['generated_ns'] - 2 * clock_error_ns):
                raise ValueError(f'invalid RX record in {path} for {(coflow, message_id, rec, index)}')
            sources.add(source)
            if arrival > end_ns:
                continue
            key = (coflow, message_id, rec, index)
            duplicates += key in arrivals
            arrivals[key] = min(arrival, arrivals.get(key, arrival))
    return arrivals, end_ns, sources, duplicates


def read_trace(path, interface, messages):
    events = {}
    if path is None:
        return events
    marker = f'disco dev={interface} '
    required = {'coflow', 'message', 'receiver', 'index', 'hold_us', 'ready_ns',
                'ref_eligible_ns', 'ref_dequeue_ns', 'eligible_ns', 'dequeue_ns'}
    with open(path, encoding='utf-8', errors='replace') as stream:
        for line in stream:
            if marker not in line:
                continue
            event = {name: int(value) for name, value in re.findall(
                r'(\w+)=([0-9]+)', line.split(marker, 1)[1])}
            key = (event.get('coflow'), event.get('message'))
            if key not in messages:
                continue
            if not required.issubset(event):
                raise ValueError('incomplete matching qdisc trace record')
            rec, index = event['receiver'], event['index']
            if rec not in range(3) or not 0 <= index < messages[key]['receivers'][rec]['count']:
                raise ValueError('qdisc trace has an unexpected receiver or packet index')
            packet_key = (*key, rec, index)
            if packet_key in events:
                raise ValueError(f'duplicate qdisc event for {packet_key}')
            events[packet_key] = event
    return events


def score(messages, arrivals, events, trace_requested, end_ns, clock_error_ns, sources, duplicates):
    message_rows, group_rows = [], []
    gaps, latencies, lateness, reference_slips = [], [], [], []
    missing_groups = invalid_groups = early_groups = 0
    for key, message in sorted(messages.items()):
        completions = {}
        for receiver, expected in message['receivers'].items():
            times = [arrivals.get((*key, receiver, index)) for index in range(expected['count'])]
            if all(value is not None for value in times):
                completions[receiver] = max(times)
            group = dict(coflow_id=key[0], message_id=key[1], receiver=receiver,
                         first_packet_dequeue_lateness_ns=None, reference_start_slip_ns=None,
                         trace_status='not_provided', eligible_ns=None, dequeue_ns=None)
            event = events.get((*key, receiver, 0))
            reference = events.get((*key, message['reference'], 0))
            if trace_requested:
                group['trace_status'] = 'missing'
                missing_groups += event is None
            if event is not None:
                hold_ns = expected['hold_us'] * 1000
                valid = (reference is not None and event['hold_us'] == expected['hold_us'] and
                         event['ref_dequeue_ns'] == reference['dequeue_ns'] and
                         event['ready_ns'] <= event['ref_eligible_ns'] <= event['ref_dequeue_ns'])
                if receiver != message['reference']:
                    valid = valid and event['eligible_ns'] == event['ref_dequeue_ns'] + hold_ns
                if valid:
                    late = event['dequeue_ns'] - event['eligible_ns']
                    lateness.append(late)
                    early_groups += late < 0
                    group.update(trace_status='early_dequeue' if late < 0 else 'verified',
                                 first_packet_dequeue_lateness_ns=late,
                                 eligible_ns=event['eligible_ns'], dequeue_ns=event['dequeue_ns'])
                    if receiver == message['reference']:
                        slip = event['dequeue_ns'] - event['ref_eligible_ns']
                        group['reference_start_slip_ns'] = slip
                        reference_slips.append(slip)
                else:
                    group['trace_status'] = 'invalid_appointment'
                    invalid_groups += 1
            group_rows.append(group)

        complete = len(completions) == 3
        gap = max(completions.values()) - min(completions.values()) if complete else None
        latency = max(completions.values()) - message['generated_ns'] if complete else None
        if complete:
            gaps.append(gap)
            latencies.append(latency)
        message_rows.append(dict(coflow_id=key[0], message_id=key[1],
                                 generated_ns=message['generated_ns'], complete=int(complete),
                                 completed_receivers=len(completions), dws_ns=gap, oml_ns=latency,
                                 **{f'completion_{r}_ns': completions.get(r) for r in range(3)}))

    total = len(messages)
    summary = dict(schema_version=1, generated_messages=total, complete_messages=len(gaps),
                   complete_delivery_ratio=len(gaps) / total, incomplete_messages=total - len(gaps),
                   observation_end_ns=end_ns, percentile_method='nearest_rank',
                   dws_ns=distribution(gaps), oml_ns=distribution(latencies),
                   first_packet_dequeue_lateness_ns=distribution(lateness),
                   reference_start_slip_ns=distribution(reference_slips),
                   trace_status='provided' if trace_requested else 'not_provided',
                   expected_receiver_groups=3 * total, missing_trace_groups=missing_groups,
                   invalid_trace_groups=invalid_groups, early_dequeue_groups=early_groups,
                   duplicate_rx_records=duplicates, timestamp_sources=sorted(sources),
                   declared_clock_error_per_host_ns=clock_error_ns,
                   dws_clock_uncertainty_ns=2 * clock_error_ns,
                   oml_clock_uncertainty_ns=2 * clock_error_ns,
                   completion_scope='all intended receivers within the observation window')
    return summary, message_rows, group_rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--manifest', required=True)
    parser.add_argument('--clients', nargs=3, required=True, metavar='CSV')
    parser.add_argument('--kernel-log')
    parser.add_argument('--interface', default='enp0s3')
    parser.add_argument('--clock-error-us', type=int, required=True,
                        help='validated maximum clock error per host against the common reference')
    parser.add_argument('--observation-end-ns', type=int)
    parser.add_argument('--measurement-floor-us', type=int,
                        help='optional measured equal-path floor; recorded separately from clock error')
    parser.add_argument('--output', required=True, help='summary JSON; companion message/group CSVs are created')
    args = parser.parse_args()
    try:
        if args.clock_error_us < 0:
            raise ValueError('clock error must be nonnegative')
        if args.measurement_floor_us is not None and args.measurement_floor_us < 0:
            raise ValueError('measurement floor must be nonnegative')
        output = Path(args.output)
        message_path, group_path = output.with_suffix('.messages.csv'), output.with_suffix('.groups.csv')
        destinations = [output.resolve(), message_path.resolve(), group_path.resolve()]
        if len(set(destinations)) != 3 or any(path.exists() for path in destinations):
            raise ValueError('use three distinct, new output paths')
        messages = read_manifest(args.manifest)
        arrivals, end_ns, sources, duplicates = read_captures(
            args.clients, messages, args.observation_end_ns, args.clock_error_us * 1000)
        events = read_trace(args.kernel_log, args.interface, messages)
        summary, message_rows, group_rows = score(
            messages, arrivals, events, args.kernel_log is not None, end_ns,
            args.clock_error_us * 1000, sources, duplicates)
        summary['declared_measurement_floor_ns'] = (
            None if args.measurement_floor_us is None else args.measurement_floor_us * 1000)
        for path, rows in ((message_path, message_rows), (group_path, group_rows)):
            with open(path, 'x', newline='', encoding='utf-8') as stream:
                writer = csv.DictWriter(stream, tuple(rows[0]))
                writer.writeheader()
                writer.writerows(rows)
        with open(output, 'x', encoding='utf-8') as stream:
            json.dump(summary, stream, indent=2)
        print(json.dumps(summary, indent=2))
    except (ValueError, OSError, KeyError, TypeError, csv.Error) as error:
        parser.exit(1, f'{error}\n')


if __name__ == '__main__':
    main()
