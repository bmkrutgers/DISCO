"""Check matched workloads and score every offered update in the D/CloudEx stress test."""
import argparse
import csv
import hashlib
import json
from collections import Counter
from pathlib import Path
from statistics import median

from analyze_paired_recovery import read_csv, write_csv
from disco_udp import TWO_PROBE_RELEASE_MS


def load(path):
    return json.loads(path.read_text())


def score(folder, config, name, repeat):
    arm = folder / f'rep-{repeat:02d}' / name
    meta = load(arm / 'run.json')
    settings = config['probe_settings'][name]
    receiver_release = name == 'cloudex-continuous'
    label = f"CloudEx-style {config['ddp_initial_headroom_ms']} ms start" if receiver_release else 'D'
    if (meta['status'] != 'complete' or not meta['sink1_restored'] or not meta['sendmmsg']
            or len(meta['roles']) != 16 or meta['warmup_updates'] != settings['warmup_updates']
            or meta['adaptive_release'] != receiver_release or meta['per_path_offsets'] == receiver_release
            or meta['weighted_recovery'] == receiver_release):
        raise ValueError(f'Incomplete or incorrectly configured arm: {arm}')
    if receiver_release:
        feedback = meta['change_source_ns']
        with (arm/'warmup-manifest.csv').open(newline='') as stream:
            first = next(csv.DictReader(stream))
        initial_ns = int(first['release_source_ns']) - int(first['created_mono_ns'])
        if int(first['message_id']) != 1 or initial_ns != TWO_PROBE_RELEASE_MS * 1_000_000:
            raise ValueError(f'Unexpected first release target: {arm}')
        if (meta['qdisc_kind'] != 'fq' or meta['access_headroom_ms'] != config['ddp_initial_headroom_ms']
                or feedback['ddp_samples_final'] <= feedback['ddp_samples_after_warmup']):
            raise ValueError(f'Adaptive receiver release did not run: {arm}')
    elif (not meta['trace_verified'] or not meta['scheduled_probes'] or meta['rounds'] != 2
            or meta['burst_request_bytes'] != 20 or meta['probe_reply_bytes'] != 28):
        raise ValueError(f'Unexpected D run: {arm}')

    offers = [row for row in read_csv(arm/'manifest.csv') if row['receiver'] == '0']
    access = read_csv(arm/'application-access.csv')
    if len(offers) != len(access) or len(offers) != settings['updates']:
        raise ValueError(f'Incomplete offer or callback data: {arm}')
    steps = load(arm/'path-changes.json')
    delays = [step['sink1_ms'] for step in steps]
    low, high = config['sink1_delay_ms']
    expected = [high if i % 2 == 0 else low for i in range(config['step_count_per_arm'])]
    if delays != expected:
        raise ValueError(f'Unexpected delay changes: {arm}')
    counts = Counter(offered=len(offers), sync1=0, sync2=0, sync5=0, deadline40=0, joint_2ms_40ms=0, joint=0,
                     skipped=0, missing=0, unbounded=0, delivered=0, weighted=0, provisional=0, multi_send_calls=0)
    due, created, joint, latency = [], [], [], []
    for i, (offer, row) in enumerate(zip(offers, access), 1):
        if (offer['coflow_id'] != row['coflow_id'] or offer['message_id'] != row['message_id']
                or int(row['message_id']) != i):
            raise ValueError(f'Unmatched offer or callback: {arm} update {i}')
        due.append(int(offer['app_due_offset_ns']))
        created.append(int(offer['created_mono_ns']))
        counts['delivered'] += int(row['receivers']) == len(meta['roles'])
        counts['multi_send_calls'] += int(offer['sendmmsg_calls'] or 0) > 1
        counts['weighted'] += offer.get('plan_origin') == 'weighted' and bool(offer.get('plan_ack_ns'))
        counts['provisional'] += offer.get('plan_origin') == 'provisional' and bool(offer.get('plan_ack_ns'))
        bounded = row['status'] == 'bounded'
        gap = float(row['gap_high_ms']) if bounded else float('inf')
        elapsed = float(row['completion_high_ms']) if bounded else float('inf')
        counts['sync1'] += gap <= 1
        counts['sync2'] += gap <= 2
        counts['sync5'] += gap <= 5
        counts['deadline40'] += elapsed <= 40
        counts['joint_2ms_40ms'] += gap <= 2 and elapsed <= 40
        if not bounded:
            counts[row['status']] += 1
        joint.append(gap <= 5 and elapsed <= 40)
        latency.append(elapsed)
    counts['joint'] = sum(joint)
    if any(a >= b for a,b in zip(due, due[1:])):
        raise ValueError(f'Non-increasing application schedule: {arm}')
    scheduled_hash = hashlib.sha256(','.join(map(str, due)).encode()).hexdigest()
    traffic = meta['cross_traffic']
    match = (scheduled_hash, traffic['seed'], tuple(delays), meta['topology'],
             config['added_forward_delay_ms'], config['step_interval_s'], config['cross_traffic_mbps'],
             config['simulator_inputs_sha256'], meta['app_jitter_seed'], meta['warmup_updates'])

    changes = []
    for i, step in enumerate(steps):
        end = steps[i+1]['before_ns'] if i+1 < len(steps) else float('inf')
        indices = [j for j,t in enumerate(created) if step['after_ns'] < t < end]
        first = next((a for a,b,c in zip(indices,indices[1:],indices[2:]) if
                      joint[a] and joint[b] and joint[c] and created[c]+latency[c]*1e6 < end), None)
        close = [j for j in indices if created[j] <= step['after_ns']+500_000_000]
        changes.append(dict(repeat=repeat, design=label, step=i+1, new_delay_ms=delays[i],
                            offers_500ms=len(close), joint_500ms=sum(joint[j] for j in close),
                            recovery_upper_ms='' if first is None else
                            round((created[first]-step['before_ns'])/1e6+latency[first], 3)))
    row = dict(repeat=repeat, design=label, **counts, tcp_seed=traffic['seed'],
               achieved_mbps=round(traffic['achieved_mbps'],2), schedule_sha256=scheduled_hash,
               final_headroom_ms=round(feedback['ddp_final_headroom_us']/1000,3) if receiver_release else '')
    return row, changes, match


def analyze(folders):
    arms, changes, matched, seen = [], [], {}, set()
    for folder in folders:
        cfg = load(folder/'campaign.json')
        if not cfg.get('stress_cloudex') or cfg['status'] != 'complete' or not cfg['router_restored']:
            raise ValueError(f'Campaign or cleanup incomplete: {folder}')
        if (set(cfg['probe_settings']) != {'D', 'cloudex-continuous'}
                or cfg['ddp_initial_headroom_ms'] != TWO_PROBE_RELEASE_MS):
            raise ValueError(f'Expected paired D and CloudEx arms with the fixed project start: {folder}')
        for rep in range(1, cfg['repeats']+1):
            for name in cfg['probe_settings']:
                row, switches, match = score(folder, cfg, name, rep)
                key = (rep,row['design'])
                if key in seen or matched.setdefault(rep,match) != match:
                    raise ValueError(f'Duplicate arm or mismatched workload: {key}')
                seen.add(key)
                arms.append(row)
                changes.extend(switches)
    summary = []
    for design in dict.fromkeys(r['design'] for r in arms):
        group = [r for r in arms if r['design'] == design]
        if len(group) != len(matched):
            raise ValueError(f'Missing repeat for {design}')
        steps = [r for r in changes if r['design'] == design]
        recoveries = [r['recovery_upper_ms'] for r in steps if r['recovery_upper_ms'] != '']
        counts = {k:sum(r[k] for r in group) for k in ('offered','sync1','sync2','sync5','deadline40','joint_2ms_40ms','joint',
                                                        'delivered','skipped','missing','unbounded','weighted','provisional')}
        summary.append(dict(design=design, repeats=len(group), **counts, switches=len(steps),
                            recovered=len(recoveries), median_recovery_upper_ms=median(recoveries) if recoveries else '',
                            **{k+'_pct':round(100*counts[k]/counts['offered'],3)
                               for k in ('sync1','sync2','sync5','deadline40','joint_2ms_40ms','joint')}))
    for suffix, rows in [('arms', arms), ('changes', changes), ('summary', summary)]:
        write_csv(folders[0]/f'cloudex-stress-{suffix}.csv', rows)
    return summary


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('campaigns', type=Path, nargs='+')
    print(json.dumps(analyze(parser.parse_args().campaigns), indent=2))
