"""Plot FQ, DISCO and matched idle runs from the local CAIDA experiment."""

import argparse
import csv
import json
import math
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.ticker import PercentFormatter


FQ, DISCO, IDLE, FLOOR = '#0072B2', '#008362', '#5D6773', '#A35217'
RECEIVER_COLORS = (DISCO, '#8B519C', '#A35217')
LOG_FLOOR_MS = 0.001
ARMS = ('fq', 'disco', 'disco-idle')
LABELS = {'fq': 'FQ', 'disco': 'DISCO', 'disco-idle': 'DISCO idle', 'fq-equal': 'FQ equal delay'}


def read_json(folder, name):
    return json.loads((folder / name).read_text(encoding='utf-8'))


def read_rows(folder, name):
    with (folder / name).open(encoding='utf-8', newline='') as stream:
        return list(csv.DictReader(stream))


def load_run(folder, arm):
    mode = 'fq' if arm in ('fq', 'fq-equal') else 'disco'
    loaded = arm != 'disco-idle'
    qdisc = read_json(folder, 'qdisc.json')
    config = read_json(folder, 'run_config.json')
    if (qdisc['mode'] != mode or config['cross_traffic'] != loaded
            or not qdisc.get('qdisc_parent') or not qdisc.get('link_mbps')):
        raise ValueError(f'{folder}: expected a shaped {arm} run.')

    metrics = read_json(folder, 'metrics.json')
    messages = read_rows(folder, 'metrics.messages.csv')
    complete = [row for row in messages if row['complete'] == '1']
    if (len(messages) != config['updates'] or len(messages) != metrics['generated_messages']
            or len(complete) != metrics['complete_messages'] or not complete):
        raise ValueError(f'{folder}: inconsistent or empty update measurements.')
    coflows = {row['coflow_id'] for row in messages}
    if len(coflows) != 1 or len({row['message_id'] for row in messages}) != len(messages):
        raise ValueError(f'{folder}: expected a single coflow with unique updates.')
    result = dict(qdisc=qdisc, config=config, coflow=coflows.pop(),
                  complete=len(complete), generated=len(messages),
                  gap=[int(row['dws_ns']) / 1e6 for row in complete],
                  completion=[int(row['oml_ns']) / 1e6 for row in complete])

    if loaded:
        traffic = read_json(folder, 'cross_traffic.json')
        windows = read_rows(folder, 'cross_tcp_windows.csv')
        rates = [float(row['tcp_rx_mbps']) for row in windows
                 if row['within_update_span'] == '1' and row['timing_valid'] == '1']
        if (traffic['tcp_sample_period_ms'] != 100 or traffic['link_mbps'] != qdisc['link_mbps']
                or not rates or len(rates) != traffic['active_tcp_windows']
                or any(not math.isfinite(rate) or rate < 0 for rate in rates)):
            raise ValueError(f'{folder}: inconsistent or empty 100 ms TCP measurements.')
        result.update(traffic=traffic, rates=rates, cdf=(folder / 'cross-cdf.txt').read_bytes())

    if mode == 'disco':
        groups = read_rows(folder, 'metrics.groups.csv')
        receivers = {str(i): [] for i in range(3)}
        group_keys = {(row['coflow_id'], row['message_id'], row['receiver']) for row in groups}
        expected = {(result['coflow'], row['message_id'], receiver)
                    for row in messages for receiver in receivers}
        if (len(groups) != len(expected) or group_keys != expected
                or any(row['trace_status'] != 'verified' for row in groups)):
            raise ValueError(f'{folder}: incomplete or invalid DISCO dequeue traces.')
        for row in groups:
            delay = int(row['first_packet_dequeue_lateness_ns'])
            if delay < 0:
                raise ValueError(f'{folder}: found a dequeue before eligibility.')
            receivers[row['receiver']].append(delay / 1e6)
        result['lateness'] = list(receivers.values())
    return result


def matched_runs(folders):
    runs = {arm: [load_run(folder, arm) for folder in folders[arm]] for arm in ARMS}
    all_runs = [run for arm in ARMS for run in runs[arm]]
    settings = {(tuple(run['config']['path_ms']), run['generated'], run['qdisc']['link_mbps'],
                 run['qdisc']['qdisc_parent']) for run in all_runs}
    if len(settings) != 1:
        raise ValueError('Match path delays, update counts, and HTB settings in all runs.')
    settings = settings.pop()
    floors = [load_run(folder, 'fq-equal') for folder in folders.get('fq-equal', [])]
    if floors:
        paths, updates, rate, parent = settings
        for run in floors:
            if (tuple(run['config']['path_ms']) != (max(paths),) * len(paths)
                    or run['generated'] != updates or run['qdisc']['link_mbps'] != rate
                    or run['qdisc']['qdisc_parent'] != parent):
                raise ValueError('Use the same bottleneck and update count, with equal slowest-path delays.')
        runs['fq-equal'] = floors
    all_runs += floors
    if len({run['coflow'] for run in all_runs}) != len(all_runs):
        raise ValueError('A coflow appears more than once. Use independent run directories.')
    traffic_runs = runs['fq'] + runs['disco'] + floors
    workloads = {(run['traffic']['workload'], run['traffic']['load_mbps'],
                  run['traffic']['connections'], run['cdf']) for run in traffic_runs}
    if len(workloads) != 1:
        raise ValueError('Use the same CAIDA workload across all loaded runs.')
    seeds = [run['traffic']['seed'] for run in runs['fq']]
    for arm in ('disco', 'fq-equal'):
        if arm in runs and [run['traffic']['seed'] for run in runs[arm]] != seeds:
            raise ValueError('Pass the loaded runs in matching CAIDA seed order.')
    return runs, settings


def pooled(runs, key):
    return [value for run in runs for value in run[key]]


def median(values):
    return sorted(values)[(len(values) - 1) // 2]


def ecdf(ax, series, xlabel, ylabel, log=False):
    xs = [value for _, _, _, values in series for value in values]
    if log:
        ax.set_xscale('log')
        lower = max(LOG_FLOOR_MS / 1.35, min(xs) / 1.35)
        upper = max(LOG_FLOOR_MS, max(xs)) * 1.2
    else:
        lower, upper = min(xs), max(xs)
        pad = max(0.5, (upper - lower) * 0.04)
        lower, upper = max(0, lower - pad), upper + pad
    ax.set(xlim=(lower, upper), ylim=(0, 1.035), xlabel=xlabel, ylabel=ylabel)
    for label, color, style, values in series:
        x = sorted(max(LOG_FLOOR_MS, value) if log else value for value in values)
        y = [rank / len(x) for rank in range(1, len(x) + 1)]
        ax.step([lower, *x, upper], [0, *y, 1], where='post', color=color, lw=2,
                linestyle=style, label=label)
    ax.set_yticks([0, 0.25, 0.50, 0.75, 1])
    ax.yaxis.set_major_formatter(PercentFormatter(1, decimals=0))
    ax.tick_params(axis='both', which='major', length=0, pad=4)
    ax.grid(color='#DFE7ED', linewidth=0.75)


def draw(runs, settings, output, note=None):
    paths, updates, rate, _ = settings
    plt.rcParams.update({'font.family': 'DejaVu Sans', 'font.size': 10,
                         'axes.spines.top': False, 'axes.spines.right': False,
                         'axes.edgecolor': '#AEBECB', 'axes.axisbelow': True,
                         'axes.labelcolor': '#233142', 'text.color': '#233142',
                         'xtick.color': '#445D70', 'ytick.color': '#445D70'})
    fig, axes = plt.subplots(2, 2, figsize=(10.5, 7.5), facecolor='white')
    fig.subplots_adjust(left=0.095, right=0.965, bottom=0.235 if note else 0.215, top=0.79,
                        wspace=0.32, hspace=0.61)
    fig.text(0.095, 0.952, 'DISCO Mode-2 under CAIDA TCP cross traffic',
             fontsize=21, fontweight='bold')
    count = len(runs['fq'])
    fig.text(0.095, 0.910, f'Single-VM pilot · {rate} Mbps shared egress · 3 receivers at '
             f'{" / ".join(map(str, paths))} ms · {count} × {updates:,} updates per mode',
             fontsize=10.5, color='#445D70')
    styles = [(LABELS['fq'], FQ, '-'), (LABELS['disco'], DISCO, '-'),
              (LABELS['disco-idle'], IDLE, '--')]
    gaps = [pooled(runs[arm], 'gap') for arm in ARMS]
    completion = [pooled(runs[arm], 'completion') for arm in ARMS[:2]]
    rates = [pooled(runs[arm], 'rates') for arm in ARMS[:2]]
    fig.text(0.095, 0.875, f'Median TCP payload throughput was {median(rates[0]):.1f} Mbps with FQ '
             f'and {median(rates[1]):.1f} Mbps with DISCO.', fontsize=10.5, color='#445D70')
    if 'fq-equal' in runs:
        styles.append((f'FQ equal delay ({max(paths)} ms)', FLOOR, '--'))
        gaps.append(pooled(runs['fq-equal'], 'gap'))
    per_receiver = [[value for run in runs['disco'] for value in run['lateness'][receiver]]
                    for receiver in range(3)]
    idle = [value for run in runs['disco-idle'] for receiver in run['lateness'] for value in receiver]
    lateness_series = [(f'Receiver {rx}', RECEIVER_COLORS[rx], '-', values)
                       for rx, values in enumerate(per_receiver)]
    lateness_series.append(('DISCO idle · pooled', IDLE, '--', idle))

    a, b, c, d = axes.flat
    ecdf(a, [(*style, values) for style, values in zip(styles, gaps)],
         'Arrival gap (ms)', 'Updates at or below', log=True)
    if a.get_xlim()[0] < 5 < a.get_xlim()[1]:
        a.axvline(5, color='#626A73', linestyle=':', linewidth=1)
        a.annotate('5 ms', xy=(5, 0.37), xytext=(4, 0), textcoords='offset points',
                   fontsize=8, va='center')
    ecdf(b, [(*style, values) for style, values in zip(styles, completion)],
         'Generation to last receiver completion (ms)', 'Updates at or below')
    ecdf(c, [(*style, values) for style, values in zip(styles, rates)],
         'TCP payload throughput (Mbps)', 'Windows at or below')
    ecdf(d, lateness_series, 'First-packet dequeue minus eligibility (ms)',
         'Groups at or below', log=True)
    for ax, title in zip(axes.flat, ('A   Arrival gap', 'B   Time to complete the update',
                                    'C   TCP throughput in 100 ms windows', 'D   Dequeue lateness')):
        ax.set_title(title, loc='left', fontsize=12, fontweight='bold', pad=8)
    a.legend(loc='upper left', frameon=False, fontsize=8)
    d.legend(loc='lower right', frameon=False, fontsize=8)

    delivery = '  ·  '.join(
        f'{LABELS[arm]} {sum(run["complete"] for run in runs[arm]):,}/'
        f'{sum(run["generated"] for run in runs[arm]):,}' for arm in runs)
    values = lambda collections: ' / '.join(f'{median(group):.2f}' for group in collections)
    caption = (
        f'Complete updates  {delivery}',
        f'Medians   A (ms) {values(gaps)}     B (ms) {values(completion)}     '
        f'C (Mbps) {values(rates)}     D (ms) {values([*per_receiver, idle])}',
        f'TCP windows  {len(rates[0]):,} FQ / {len(rates[1]):,} DISCO within the update span. '
        'A and D display values ≤1 µs at 1 µs.',
    )
    if note:
        caption += (note,)
    for line, y in zip(caption, (0.132, 0.099, 0.066, 0.033)):
        fig.text(0.095, y, line, fontsize=8.5, color='#445D70')
    fig.savefig(output, dpi=280, facecolor='white')
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--fq', type=Path, nargs=3, required=True)
    parser.add_argument('--disco', type=Path, nargs=3, required=True)
    parser.add_argument('--idle', type=Path, nargs=3, required=True)
    parser.add_argument('--floor', type=Path, nargs=3, default=[], help='matched equal-delay FQ runs')
    parser.add_argument('--note', help='optional figure footnote')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    try:
        runs, settings = matched_runs({'fq': args.fq, 'disco': args.disco, 'disco-idle': args.idle,
                                       'fq-equal': args.floor})
        draw(runs, settings, args.output, args.note)
    except (KeyError, OSError, ValueError) as error:
        parser.exit(1, f'{error}\n')


if __name__ == '__main__':
    main()
