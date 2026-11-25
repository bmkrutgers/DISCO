"""Send a PICO round for each DISCO application batch and join its egress trace."""
import csv
import errno
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path


def replies_path(manifest):
    path = Path(manifest)
    return path.with_name(path.stem + '-beacon-replies.csv')


@contextmanager
def batch_beacons(paths, token, coflow, manifest):
    from router import BEACON, beacon_sockets

    with ExitStack() as stack:
        sockets = beacon_sockets(stack, paths)
        slots = {sock:paths[role]['priority_slot'] for sock,role in sockets.items()}
        for sock in sockets:
            sock.setblocking(False)
        replies = {}
        submitted = set()

        def submit(message):
            request = BEACON.pack(token, message, (0x42415443 << 32) | coflow)
            complete = True
            for sock,slot in slots.items():
                try:
                    sock.send(request)
                    submitted.add((message, slot))
                except OSError as error:
                    if error.errno not in (errno.ECONNREFUSED, errno.EAGAIN, errno.EWOULDBLOCK, errno.ENOBUFS):
                        raise
                    complete = False
            return complete

        def drain():
            for sock,slot in slots.items():
                while True:
                    try:
                        data = sock.recv(128)
                    except (BlockingIOError, ConnectionRefusedError):
                        break
                    seen = time.monotonic_ns()
                    if len(data) == BEACON.size:
                        session, message, ingress = BEACON.unpack(data)
                        key = message, slot
                        if session == token and ingress and key in submitted:
                            replies.setdefault(key, (ingress, seen))

        yield submit, drain
        drain()
        with replies_path(manifest).open('x', newline='') as stream:
            writer = csv.writer(stream)
            writer.writerow(('coflow_id','message_id','receiver','beacon_ingress_sink_ns','beacon_reply_source_ns'))
            for (message,slot), stamps in sorted(replies.items()):
                writer.writerow((coflow,message,slot,*stamps))


def batch_timing(folder, receivers):
    """Join by wire identity, retaining each offer including misses. Times in ns."""
    from collections import defaultdict
    from mode2_metrics import distribution

    beacons, packets = defaultdict(dict), defaultdict(dict)
    with (folder/'dequeue.log').open() as stream:
        for line in stream:
            f = dict(v.split('=',1) for v in line.split() if '=' in v)
            if 'batch_beacon' in f:
                target = beacons[int(f['batch_beacon']), int(f['message'])]
                key, value = int(f['receiver']), int(f['probe_ns'])
            elif 'coflow' in f:
                target = packets[int(f['coflow']), int(f['message'])]
                key = int(f['receiver']), int(f['index'])
                value = tuple(int(f[k]) for k in ('ready_ns','eligible_ns','dequeue_ns'))
            else:
                continue
            if key in target:
                raise ValueError('Duplicate packet identity in sender trace')
            target[key] = value

    samples = defaultdict(list)
    offers = complete = replies_seen = 0
    fields = ('phase','coflow_id','message_id','beacon_seq','receiver','packet_index','plan_status',
              'created_ns','beacon_dequeue_ns','plan_start_ns','decision_ns','app_ready_ns',
              'app_eligible_ns','app_dequeue_ns','beacon_ingress_sink_ns','beacon_reply_source_ns',
              'creation_to_beacon_us','plan_start_minus_beacon_us','ready_minus_beacon_us',
              'eligible_minus_beacon_us','app_minus_beacon_us')
    with (folder/'batch-beacon-timing.csv').open('w', newline='') as output:
        writer = csv.writer(output)
        writer.writerow(fields)
        for phase,filename in [('warmup','warmup-manifest.csv'), ('measured','manifest.csv')]:
            manifest = folder/filename
            if not manifest.exists() and phase == 'warmup':
                continue
            with replies_path(manifest).open() as stream:
                replies = {(int(r['coflow_id']),int(r['message_id']),int(r['receiver'])):
                           (int(r['beacon_ingress_sink_ns']),int(r['beacon_reply_source_ns']))
                           for r in csv.DictReader(stream)}
            with manifest.open() as stream:
                for r in csv.DictReader(stream):
                    flow, msg, slot = (int(r[k]) for k in ('coflow_id','message_id','receiver'))
                    seq = int(r['beacon_seq'])
                    created, start = int(r['created_mono_ns']), int(r['plan_start_ns'])
                    group = beacons.get((flow,msg), {})
                    app = packets.get((flow,msg), {})
                    beacon = group.get(slot)
                    reply = replies.get((flow,msg,slot), ('',''))
                    if seq != msg or (reply[0] and beacon is None) or (beacon is not None and beacon < created):
                        raise ValueError(f'Unmatched beacon at {(flow,msg,slot)}')
                    if slot == 0:
                        if group and set(group) != set(range(receivers)):
                            raise ValueError(f'Partial beacon dequeue at {(flow,msg)}')
                        if app and (not group or min(v[2] for v in app.values()) < max(group.values())):
                            raise ValueError(f'Application dequeued before its beacon round at {(flow,msg)}')
                        if r.get('first_send_ns') and len(app) != receivers*int(r['packet_count']):
                            raise ValueError(f'Missing application dequeue evidence at {(flow,msg)}')
                        if phase == 'measured':
                            offers += 1
                            complete += bool(group)
                            if group:
                                last = max(group.values())
                                samples['creation_to_first_beacon_us'].append((min(group.values())-created)/1000)
                                samples['creation_to_last_beacon_us'].append((last-created)/1000)
                                samples['plan_start_minus_last_beacon_us'].append((start-last)/1000)
                                if app:
                                    ready = min(v[0] for v in app.values())
                                    samples['app_ready_minus_last_beacon_us'].append((ready-last)/1000)
                                    samples['last_beacon_to_first_app_dequeue_us'].append((min(v[2] for v in app.values())-last)/1000)
                    if phase == 'measured' and reply[0]:
                        replies_seen += 1
                    for index in range(int(r['packet_count'])):
                        ready, eligible, actual = app.get((slot,index), (None,None,None))
                        deltas = [(v-beacon)/1000 if v is not None and beacon is not None else None
                                  for v in (start, ready, eligible, actual)]
                        writer.writerow((phase,flow,msg,seq,slot,index,r['pico_status'],created,beacon,start,
                                         r['decision_ns'],ready,eligible,actual,*reply,
                                         (beacon-created)/1000 if beacon is not None else None,*deltas))
    return dict(offered_batches=offers, complete_beacon_rounds=complete, received_beacon_replies=replies_seen,
                **{name:distribution(samples[name]) for name in ('creation_to_first_beacon_us',
                   'creation_to_last_beacon_us','plan_start_minus_last_beacon_us',
                   'app_ready_minus_last_beacon_us','last_beacon_to_first_app_dequeue_us')})
