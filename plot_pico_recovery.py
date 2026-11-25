"""Graph recorded PICO inversions, including paired DISCO runs and phase sweeps."""
import argparse
import csv
import json
import math
from pathlib import Path
from statistics import median

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.backends.backend_pdf import PdfPages
from matplotlib.lines import Line2D
from matplotlib.ticker import FixedFormatter, FixedLocator, NullLocator, PercentFormatter, ScalarFormatter

from pico_recovery import settled_holds
from run_pico_disco import PICO, ROOT, ROLES, arrival_interval, distribution, score

COLORS = {'PICO': '#555555', 'FQ': '#0072B2', 'DISCO': '#008364'}
PHASES = ['warmup', 'before', 'change_command', 'transition', 'after']
PANEL_LABELS = {
    'Long bursts': '100 rounds per forecast\nProbe pause at step · no early withdrawal',
    'Short bursts': '25 rounds per forecast\nProbe pause at step · no early withdrawal',
    'Early withdrawal': '25 rounds per forecast · early withdrawal\nProbes pause during router change',
    'Continuous step': '25 rounds per forecast · early withdrawal\nProbes continue during router change',
}


def read_json(path):
    return json.loads(path.read_text(encoding='utf-8'))


def recordings(root):
    runs = []
    for file in sorted(root.rglob('run.json')):
        m = read_json(file)
        folder = file.parent
        if not (m.get('inversion_requested') or m.get('arm') in ('fq', 'disco')):
            continue
        arm = m.get('arm', 'pico').upper()
        if arm == 'PICO':
            condition = 'Standalone'
        elif m.get('requested_phase'):
            condition = folder.parent.name
        elif m.get('continuous_change'):
            condition = 'Continuous step'
        elif m.get('early_withdrawal'):
            condition = 'Early withdrawal'
        else:
            condition = 'Short bursts' if m.get('rounds', 100) == 25 else 'Long bursts'
        metrics = read_json(folder/'metrics.json') if (folder/'metrics.json').exists() else {}
        marker = m.get('delay_change', {})
        change = m.get('change_source_ns') or (
            dict(before_ns=marker['start_ns'], after_ns=marker['end_ns']) if arm == 'PICO' and marker else {})
        # A failed or truncated recording cannot establish persistence through the planned end.
        events = []
        if change and m['status'] in ('complete', 'partial') and (folder/'observations.jsonl').exists():
            with (folder/'observations.jsonl').open() as stream:
                events = [json.loads(line) for line in stream]
        observed = len(events) == m.get('bursts', 10) and bool(events)
        recovery = settled_holds(events, change) if observed else {}
        latency = recovery.get('latency_ms') or (None, None)
        summary = dict(run=str(folder.relative_to(root)), condition=condition, arm=arm,
                       status=m['status'], requested_phase=m.get('requested_phase'),
                       observed_phase=m.get('observed_phase'), recovered=recovery.get('recovered'),
                       settled_burst=recovery.get('burst'), correct_publications=recovery.get('consecutive_publications'),
                       lower_ms=latency[0], upper_ms=latency[1])
        if change and observed and (folder/'manifest.csv').exists():
            with (folder/'manifest.csv').open() as stream:
                decisions = [r for r in csv.DictReader(stream) if r['receiver'] == '0']
            old = [int(r['decision_ns']) for r in decisions
                   if r['pico_status'] == 'ready' and r['reference_receiver'] == '2']
            summary['old_reference_after_step'] = sum(t > change['after_ns'] for t in old)
            summary['old_reference_inside_step_bracket'] = sum(change['before_ns'] <= t <= change['after_ns'] for t in old)
        withdrawals = metrics.get('change_timing', {}).get('withdrawals', [])
        if withdrawals:
            summary['withdrawal_low_ms'], summary['withdrawal_high_ms'] = withdrawals[0]['latency_ms']
        if metrics.get('change_timing'):
            summary['crossing_probe_gap_ms'] = metrics['change_timing']['max_sink1_tx_gap_across_window_ms']
        runs.append((summary, metrics, folder, change))
    return runs


def recovery_plot(runs):
    fig, ax = plt.subplots(figsize=(9, max(4.6, 1.8 + .38 * len(runs))), layout='constrained')
    for y, (s, _, _, _) in enumerate(runs):
        a, b = s['lower_ms'], s['upper_ms']
        if a is None:
            ax.text(.01, y, 'Unobserved' if s['recovered'] is None else 'Unrecovered',
                    transform=ax.get_yaxis_transform(), va='center')
            continue
        color = COLORS[s['arm']]
        ax.plot([a,b], [y,y], color=color, lw=3, marker='|', ms=10)
        ax.annotate(f'{a:.0f}–{b:.0f}', (b,y), (6,0), textcoords='offset points', va='center', fontsize=9)
    labels = [f"{s['condition']}  ·  {s['arm']}" for s, *_ in runs]
    ax.set_yticks(range(len(labels)), labels)
    ax.invert_yaxis()
    ax.set_xlim(0, max([s['upper_ms'] or 0 for s, *_ in runs]+[1])*1.17)
    ax.set_xlabel('Time from path change to settled PICO holds (ms)')
    ax.grid(axis='x', alpha=.25)
    ax.set_title('How long until PICO consistently predicts the new holds?', loc='left', weight='bold')
    fig.supxlabel('First fresh sink-1 reference with all holds within 1 ms of [0, 35, 15] ms through the final publication.\n'
                  'Each bar spans timing uncertainty for a single inversion. Both traffic arms observe PICO.', fontsize=9)
    return fig


def skew_plot(runs):
    pairs = {}
    for s, metrics, folder, _ in runs:
        if s['arm'] != 'PICO' and metrics:
            pairs.setdefault(folder.parent, []).append((s, metrics))
    if not pairs:
        return None
    fig, axes = plt.subplots(math.ceil(len(pairs)/2), 2, figsize=(10, 3.5*math.ceil(len(pairs)/2)),
                             squeeze=False, sharey=True, layout='constrained')
    for ax, pair in zip(axes.flat, pairs.values()):
        for s, metrics in pair:
            for i, phase in enumerate(PHASES):
                d = metrics['by_send_phase'].get(phase, {}).get('skew_upper_ms', {})
                if d.get('samples'):
                    x = i + (-.13 if s['arm']=='FQ' else .13)
                    ax.plot([x,x], [d['p50'],d['p99']], color=COLORS[s['arm']], lw=1.7)
                    ax.scatter(x, d['p50'], color=COLORS[s['arm']], s=21)
                    ax.scatter(x, d['p99'], marker='_', color=COLORS[s['arm']], s=70)
        ax.set_xticks(range(5), ['Warmup','Before','Change','Transition','After'], fontsize=8)
        ax.set_yscale('log')
        ax.set_yticks([.3,1,3,10,35,60])
        ax.yaxis.set_major_formatter(ScalarFormatter())
        ax.grid(axis='y', alpha=.2)
        label = pair[0][0]['condition']
        ax.set_title(PANEL_LABELS.get(label, label), loc='left', fontsize=10)
    for ax in list(axes.flat)[len(pairs):]:
        ax.set_visible(False)
    fig.suptitle('Arrival skew during inversion', weight='bold')
    fig.supylabel('Upper bound on arrival skew (ms, log scale)', fontsize=10)
    fig.supxlabel('Blue = FQ     Green = DISCO     Dot = p50     Bar tip = p99     Only clock-bounded updates', fontsize=10)
    return fig


def receiver_intervals(folder, events):
    arrivals = {}
    for i, role in enumerate(ROLES):
        clocks = [e[k][role] for e in events for k in ('clock_before', 'clock_after')]
        with (folder/f'client{i}.csv').open() as stream:
            for r in csv.DictReader(stream):
                if r['timestamp_source'] != 'kernel_rx' or int(r['receiver']) != i or r['packet_index'] != '0':
                    raise ValueError(f'Unexpected receiver record in {folder}')
                key = (r['coflow_id'], r['message_id'], i)
                stamp = int(r['client_rx_ns'])
                if key not in arrivals or stamp < arrivals[key][0]:
                    arrivals[key] = stamp, arrival_interval(r, clocks)
    with (folder/'manifest.csv').open() as stream:
        for r in csv.DictReader(stream):
            if r['receiver'] == '0':
                bounds = [arrivals.get((r['coflow_id'], r['message_id'], i), (None,None))[1] for i in range(3)]
                if all(bounds):
                    yield int(r['decision_ns']), bounds


def receiver_trace(pair, condition):
    fig, axes = plt.subplots(2, 1, figsize=(10, 6.6), sharex=True, sharey=True, layout='constrained')
    for arm, ax in zip(('fq', 'disco'), axes):
        folder = pair/arm
        with (folder/'observations.jsonl').open() as stream:
            events = [json.loads(line) for line in stream]
        change = read_json(folder/'run.json')['change_source_ns']
        zero = change['before_ns']
        ax.axvspan(0, (change['after_ns']-zero)/1e6, color='#c8cdd0', alpha=.55)
        received = list(receiver_intervals(folder,events))
        rows = [(t,b) for t,b in received if -400 <= (t-zero)/1e6 <= 850]
        metrics = read_json(folder/'metrics.json')
        burst = metrics.get('first_new_reference_burst')
        if burst:
            switch = events[burst-1]['published_source_ns']
            last = [(max(hi for _,hi in b)-t)/1e6 for t,b in received if t >= switch]
            if last:
                ax.text(.99,.91,f"After switch · last receiver p50 upper bound {distribution(last)['p50']:.1f} ms",
                        ha='right',va='top',transform=ax.transAxes,fontsize=9,
                        bbox=dict(facecolor='white',edgecolor='none',alpha=.85))
        for i,(color,marker,size) in enumerate([('#AA4499','o',8), ('#0072B2','s',5), ('#D55E00','+',6)]):
            # Nested symbols keep coincident receiver arrivals visible.
            ax.errorbar([(t-zero)/1e6 for t,_ in rows], [((b[i][0]+b[i][1])/2-t)/1e6 for t,b in rows],
                        yerr=[(b[i][1]-b[i][0])/2e6 for _,b in rows], linestyle='none', marker=marker,
                        markerfacecolor='none', markersize=size, color=color, elinewidth=1, label=ROLES[i])
        if arm == 'disco':
            timing = metrics['change_timing']
            for w in timing['withdrawals']:
                ax.axvline(w['latency_ms'][1], ls=':', color='#444444')
            if timing['new_reference_latency_ms']:
                ax.axvline(timing['new_reference_latency_ms'][1], ls='--', color='#444444')
        ax.set_title('FQ baseline · zero holds' if arm == 'fq' else 'PICO + DISCO · per-receiver holds',
                     loc='left', fontsize=11)
        ax.grid(axis='y', alpha=.22)
    axes[0].legend(loc='upper left', ncol=3, fontsize=9)
    axes[-1].set_xlabel('Sender decision time relative to earliest possible router change (ms)')
    fig.suptitle('When did each receiver get its copy?\n'+PANEL_LABELS.get(condition,condition).replace('\n',' · '),
                 weight='bold', fontsize=12)
    fig.supylabel('Time from sender decision to kernel reception (ms)', fontsize=11)
    fig.supxlabel('One column of three symbols per fully bounded update. Whiskers show clock bounds.\n'
                  'Shading spans the router command. Dotted line = withdrawal. Dashed line = new reference.', fontsize=9)
    return fig


def transition_plot(folder, change, metrics):
    with (folder/'observations.jsonl').open() as stream:
        events = [json.loads(line) for line in stream]
    zero = change['before_ns']
    def ms(t):
        return (t-zero)/1e6
    fig, axes = plt.subplots(3, 1, figsize=(9.4, 7), sharex=True, layout='constrained')
    window = ms(change['after_ns'])
    for role, color in zip(ROLES, ['#AA4499','#0072B2','#D55E00']):
        samples = [r for e in events for r in e['samples'] if r['sink']==role and r['status']=='ok']
        axes[0].scatter([ms(r['tx_router_ns']) for r in samples], [r['forward_mid_ms'] for r in samples],
                        s=6, color=color, label=role)
        ts, holds = [], []
        for e in events:
            when = e.get('withdrawal', {}).get('withdrawn_source_ns')
            if when:
                ts.append(ms(when))
                holds.append(0)
            ts.append(ms(e['published_source_ns']))
            v = e['forecast']
            holds.append(v['hold_ns'][role]/1e6 if v and v.get('hold_ns') else float('nan'))
        axes[1].step(ts, holds, where='post', color=color, lw=1.8)
    axes[0].legend(loc='center left', bbox_to_anchor=(1, .5), frameon=False)
    for t, bounds in receiver_intervals(folder,events):
        if -150 <= ms(t) <= 650:
            upper = max(a[1]-b[0] for i,a in enumerate(bounds) for j,b in enumerate(bounds) if i!=j)/1e6
            axes[2].scatter(ms(t), upper, s=29, color=COLORS['DISCO'])
    timing = metrics['change_timing']
    for ax, label in zip(axes, ['Probe delay\nmidpoint (ms)', 'Hold vector with\nwithdrawal (ms)', 'Arrival skew\nupper bound (ms)']):
        ax.axvspan(0, window, color='#B6B7BA', alpha=.45)
        for withdrawal in timing['withdrawals']:
            ax.axvline(withdrawal['latency_ms'][1], ls=':', color='#555555')
        if timing['new_reference_latency_ms']:
            ax.axvline(timing['new_reference_latency_ms'][1], ls='--', color='#333333')
        ax.set_ylabel(label)
        ax.grid(axis='y', alpha=.2)
    axes[-1].set_xlim(-150,650)
    axes[-1].set_xlabel('Time relative to the earliest possible path change (ms)')
    axes[0].set_title('DISCO during one continuous inversion', loc='left', weight='bold')
    fig.supxlabel('Shaded = router change bracket      Dotted = withdrawal      Dashed = new reference publication', fontsize=9)
    return fig


def write_rows(path, rows):
    if rows:
        with path.open('w', newline='') as stream:
            writer = csv.DictWriter(stream, fieldnames=list(dict.fromkeys(k for r in rows for k in r)))
            writer.writeheader()
            writer.writerows(rows)


def paired_samples(runs):
    """Replay the receiver scorer and verify each empirical distribution against its saved summary."""
    pairs = {}
    for s, metrics, folder, change in runs:
        if s['arm'] == 'PICO' or not metrics:
            continue
        with (folder/'observations.jsonl').open() as stream:
            events = [json.loads(line) for line in stream]
        samples = {}
        score(folder, events, change, continuous='change_timing' in metrics, upper_samples=samples)
        windows = {}
        for label, phases in [('Whole run', PHASES), ('Before change', ['before']),
                              ('During change', ['change_command', 'transition']), ('After recovery', ['after'])]:
            values = sorted(x for phase in phases for x in samples.get(phase, []))
            stats = [metrics['by_send_phase'][p] for p in phases if p in metrics['by_send_phase']]
            windows[label] = dict(values=values, sent=sum(p['sent'] for p in stats),
                                  delivered=sum(p['complete'] for p in stats))
        for p, saved in metrics['by_send_phase'].items():
            if distribution(samples.get(p, [])) != saved['skew_upper_ms']:
                raise ValueError(f'{folder}: replay disagrees with saved arrival skew in {p}')
        pairs.setdefault(folder.parent, {})[s['arm']] = (s['condition'], windows)
    return {p: arms for p, arms in pairs.items() if set(arms) == {'FQ', 'DISCO'}}


def first_to_last_page(trials, xmax):
    cols = 2 if len(trials) > 1 else 1
    rows = math.ceil(len(trials)/cols)
    fig, axes = plt.subplots(rows, cols, figsize=(5.8*cols+1, 3.4*rows+1.5), squeeze=False)
    fig.subplots_adjust(left=.09 if cols==2 else .13, right=.98, top=1-.97/fig.get_figheight(),
                        bottom=.84/fig.get_figheight(), hspace=.65, wspace=.22)
    for ax, arms in zip(axes.flat, trials):
        condition = arms['DISCO'][0]
        ax.set_title(PANEL_LABELS.get(condition, condition), loc='left', fontsize=10, weight='bold')
        ax.axvline(1, ls=':', color='#888888', lw=1)
        coverage = []
        for arm, label, style in [('DISCO','PICO + DISCO','-'), ('FQ','FQ','--')]:
            group = arms[arm][1]['Whole run']
            values = group['values']
            n = len(values)
            coverage.append(f"{label} {n}/{group['sent']}")
            if n:
                ax.step([0,*values,xmax], [0,*[i*100/n for i in range(1,n+1)],100],
                        where='post',color=COLORS[arm],ls=style,lw=2.4)
                pct = 100*sum(v <= 1 for v in values)/n
                if arm == 'DISCO':
                    ax.annotate(f'{pct:.1f}% within 1 ms', (1,pct), (8,-14 if pct>85 else 7),
                                textcoords='offset points',color=COLORS[arm],weight='bold',fontsize=9)
                    ax.scatter(1,pct,color=COLORS[arm],s=18,zorder=4)
        ax.set(xlim=(-.35, xmax), ylim=(-2,104), yticks=[0,25,50,75,100])
        ax.yaxis.set_major_formatter(PercentFormatter(100,decimals=0))
        ax.grid(axis='y',alpha=.22)
        ax.spines[['top','right']].set_visible(False)
        ax.set_xlabel('Bounded / sent     '+ '     '.join(coverage),fontsize=8)
    for ax in list(axes.flat)[len(trials):]:
        ax.set_visible(False)
    fig.suptitle('Same update, three receivers', x=.06, y=.99, ha='left', size=16, weight='bold')
    fig.legend(handles=[Line2D([],[],color=COLORS['DISCO'],lw=2.4,label='PICO + DISCO'),
                        Line2D([],[],color=COLORS['FQ'],ls='--',lw=2.4,label='FQ baseline')],
               loc='upper left', bbox_to_anchor=(.05,1-.25/fig.get_figheight()),frameon=False,ncol=2,fontsize=9)
    fig.supylabel('Cumulative share of bounded updates', x=.012, fontsize=10)
    fig.text(.54,.32/fig.get_figheight(),'First-to-last receiver gap for the same update (ms, upper bound)',
             ha='center',fontsize=10)
    fig.text(.54,.08/fig.get_figheight(),'Whole run, including warmup and the path change.',ha='center',fontsize=9)
    return fig


def export_first_to_last(pairs, out):
    trials = list(pairs.values())
    largest = max((v for arms in trials for _,windows in arms.values()
                   for v in windows['Whole run']['values']), default=0)
    xmax = max(55, 5*math.ceil(largest/5))
    with PdfPages(out/'first-to-last-receiver-cdfs.pdf') as pdf:
        for offset in range(0,len(trials),4):
            page = first_to_last_page(trials[offset:offset+4], xmax)
            suffix = '' if offset == 0 else f'-{offset//4+1}'
            page.savefig(out/f'first-to-last-all-experiments{suffix}.png', dpi=180)
            pdf.savefig(page)
            plt.close(page)
        if len(trials)>1:
            for arms in trials:
                page = first_to_last_page([arms], xmax)
                pdf.savefig(page)
                plt.close(page)


def cdf_panel(ax, arms, window, title):
    data = {arm: windows[window] for arm, (_, windows) in arms.items()}
    values = [x for group in data.values() for x in group['values']]
    left, right = min([.2, *values]), max([65, *values])
    # A linear axis also supports zero skew if a later trace contains an exact zero bound.
    ticks = [.25, 1, 5, 15, 35, 50]
    if left > 0:
        ax.set_xscale('log')
    ax.xaxis.set_major_locator(FixedLocator(ticks))
    ax.xaxis.set_major_formatter(FixedFormatter(['0.25','1','5','15','35','50']))
    ax.xaxis.set_minor_locator(NullLocator())
    ax.set_xlim(left, right)
    ax.set_ylim(-.025, 1.04)
    ax.set_yticks([0,.25,.5,.75,1])
    ax.yaxis.set_major_formatter(PercentFormatter(1, decimals=0))
    ax.grid(axis='y', color='#DFE4E7', lw=.8)
    ax.axvline(1, color='#727D83', lw=1.1, linestyle=':')
    details = []
    for arm, label in [('DISCO','PICO + DISCO'), ('FQ','FQ')]:
        group = data[arm]
        xs = group['values']
        n = len(xs)
        details.append(f"{label} {n}/{group['sent']}")
        if n:
            ys = [i/n for i in range(1, n+1)]
            ax.step([left,*xs,right], [0,*ys,1], where='post', lw=2.6,
                    color=COLORS[arm], linestyle='-' if arm == 'DISCO' else '--')
            y = sum(x <= 1 for x in xs)/n
            ax.scatter(1, y, color=COLORS[arm], s=27, zorder=5, clip_on=False)
            ax.annotate(f'{100*y:.1f}%'.replace('.0%', '%'), (1,y), xytext=(6, -14 if y>.84 else 6),
                        textcoords='offset points', color=COLORS[arm], weight='bold', fontsize=9)
    ax.set_title(title, loc='left', fontsize=10.8, weight='bold', pad=9)
    ax.set_xlabel('Bounded / sent:  ' + '    '.join(details), fontsize=8.7, labelpad=9)
    ax.spines[['top','right']].set_visible(False)


def cdf_page(panels, title, caption):
    nrows = math.ceil(len(panels)/2)
    fig, axes = plt.subplots(nrows, 2, figsize=(10.6, 3.2+3.05*nrows), squeeze=False)
    fig.subplots_adjust(top=1-1.30/fig.get_figheight(), bottom=1.62/fig.get_figheight(),
                        left=.1, right=.98, wspace=.22, hspace=.80)
    for ax, (arms, window, heading) in zip(axes.flat, panels):
        cdf_panel(ax, arms, window, heading)
    for ax in list(axes.flat)[len(panels):]:
        ax.set_visible(False)
    fig.suptitle(title, x=.065, y=.98, ha='left', fontsize=16, weight='bold')
    handles = [Line2D([],[],color=COLORS['DISCO'], lw=2.6, label='PICO + DISCO'),
               Line2D([],[],color=COLORS['FQ'], lw=2.6, ls='--', label='FQ baseline'),
               Line2D([],[],color='#727D83', ls=':', label='1 ms target')]
    fig.legend(handles=handles, loc='upper left', bbox_to_anchor=(.055,1-.30/fig.get_figheight()),
               frameon=False, ncol=3, fontsize=9)
    fig.supylabel('Share of bounded updates', x=.012, fontsize=11)
    fig.text(.54,.85/fig.get_figheight(),'Upper bound on first-to-last receiver arrival gap (ms)', ha='center', fontsize=11)
    fig.text(.075,.14/fig.get_figheight(),caption, ha='left', va='bottom', fontsize=9, color='#374951', linespacing=1.45)
    return fig


def measurement_guide():
    fig = plt.figure(figsize=(10.6, 8.8))
    def entry(y, heading, body):
        fig.text(.065,y,heading,va='top',size=12,weight='bold',color='#13485B')
        fig.text(.065,y-.034,body,va='top',size=10.5,linespacing=1.48)
    fig.text(.065,.965,'What changes in each experiment?',size=20,weight='bold',va='top')
    entry(.89,'Testbed and baseline',
          'One source sends one copy of each update to each of three Linux receivers. Sink-1 steps from 15 to 65 ms.\n'
          'Sink-2 stays at 30 ms and sink-3 at 50 ms. FQ uses the prototype’s fair-queue path with zero holds.\n'
          'Both arms run PICO. DISCO applies PICO’s holds to outgoing data packets.')
    entry(.745,'A probe round, a burst and a hold',
          'In one round PICO sends one beacon per receiver. A burst groups rounds for one forecast publication.\n'
          'Beacons target 100 rounds/s within each burst. Long bursts use 10 batches of 100 rounds and short bursts\n'
          'use 40 batches of 25. Both send 1,000 beacons per receiver. Publication also takes calibration and reply time.\n'
          'A hold delays sending a copy on a faster path so it can arrive alongside the slowest copy.')
    entry(.57,'Early withdrawal and the router step',
          'PICO withdraws a forecast if the same held path is provably slower than the reference in two consecutive\n'
          'rounds. DISCO then applies zero holds until a fresh forecast is available. In the first three configurations,\n'
          'probing waits for the controller to acknowledge the step. In the fourth, probes continue on their normal\n'
          'schedule while the router makes one abrupt change. Data traffic continues throughout all four runs.')
    entry(.395,'How to read the CDF and timing phases',
          'For each update, match all three kernel receive timestamps by update ID and bound clock offsets. The CDF\n'
          'shows the fraction of fully bounded updates whose worst-case arrival gap is at most the x-axis value.\n'
          'Warmup ends at first publication. Before ends when the change command starts. Change spans the command\n'
          'uncertainty bracket. Transition lasts until the fresh sink-1 reference. After starts at that publication.\n'
          'The 1 ms reporting threshold matches the scheduler bucket. p50 is the median and p99 the 99th percentile.')
    fig.text(.065,.174,'Published measurement methods',size=12,weight='bold',color='#13485B')
    for y,label,url in [
        (.138,'Miller & Kamal, FlexTDMA++, §VI. Maximum arrival gap per source frame and time to baseline.',
         'https://www.ece.iastate.edu/~kamal/Docs/mk12a.pdf'),
        (.098,'Xu & Li, Synchronized End-to-End Multicast, Figs. 4–5. Last-packet delay per frame in four cells.',
         'https://iqua.ece.toronto.edu/papers/milcom98.pdf'),
        (.058,'Ravindran & Bansal, Delay Compensation Protocols, §6.4.1. Slip frequency, spacing and severity.',
         'https://engineering.purdue.edu/~ece624/papers/ravindran_bansal.pdf')]:
        fig.text(.065,y,label,fontsize=10,color='#006592',url=url)
    return fig


def exchange_comparison(pair, arms):
    """Pair bounded arrival alignment with the cost of reaching the last receiver."""
    fig, (ax, notes) = plt.subplots(1, 2, figsize=(11, 5.6), gridspec_kw={'width_ratios':[1,1.05]})
    fig.subplots_adjust(left=.085, right=.98, top=.82, bottom=.21, wspace=.23)
    notes.axis('off')
    fig.suptitle('What does tighter arrival alignment cost?', fontsize=18, weight='bold', x=.06, ha='left')
    fig.text(.06,.893,'Three-sink Emulab inversion  |  '+arms['DISCO'][0],fontsize=11)
    for arm in ('FQ','DISCO'):
        folder = pair/arm.lower()
        switch_burst = read_json(folder/'metrics.json')['first_new_reference_burst']
        with (folder/'observations.jsonl').open() as stream:
            events = [json.loads(line) for line in stream]
        rows = list(receiver_intervals(folder, events))
        for window, marker in [('Whole run','o'), ('After recovery','s')]:
            if window == 'After recovery' and not switch_burst:
                continue
            start = events[switch_burst-1]['published_source_ns'] if window == 'After recovery' else 0
            last = [(max(hi for _, hi in bounds)-t)/1e6 for t,bounds in rows if t >= start]
            values = arms[arm][1][window]['values']
            if len(last) != len(values):
                raise ValueError(f'{folder}: coverage mismatch for {window}')
            if values:
                ax.scatter(100*sum(v<=1 for v in values)/len(values), distribution(last)['p50'], marker=marker,
                           facecolors=COLORS[arm] if marker=='o' else 'none',edgecolors=COLORS[arm],
                           s=45 if marker=='o' else 120, linewidths=1.8)
    ax.set(xlim=(-6,106), xlabel='Bounded updates aligned within 1 ms (%)',
           ylabel='Median upper bound from decision to last arrival (ms)')
    ax.set_ylim(bottom=0)
    ax.grid(alpha=.22)
    ax.set_axisbelow(True)
    ax.legend(handles=[Line2D([],[],color=COLORS['FQ'],label='FQ'),
                       Line2D([],[],color=COLORS['DISCO'],label='PICO + DISCO')],loc='lower center',frameon=False)
    notes.text(0,.98,'CloudEx  ·  HotOS 2021',va='top',weight='bold',fontsize=13,
               url='https://anirudhsk.github.io/papers/cloudex_hotos.pdf')
    notes.text(0,.87,'Figures 4b and 5b count an item as late if any\ngateway misses its designated release time.\n'
               'They plot the late-item fraction against average\ntime in the gateway hold/release buffer, varying\n'
               'static and adaptive delay settings.',va='top',fontsize=10.4,linespacing=1.45)
    notes.text(0,.44,'DBO  ·  SIGCOMM 2023',va='top',weight='bold',fontsize=13,
               url='https://www.microsoft.com/en-us/research/wp-content/uploads/2023/09/sigcomm23-final811.pdf')
    notes.text(0,.33,'Tables 2 and 3 score the ordering of competing\ntrades by participant response time. Trade latency\n'
               'covers outbound data and return-order forwarding,\nwith the participant’s reaction time subtracted.',va='top',
               fontsize=10.4,linespacing=1.45)
    fig.text(.06,.082,'Circle = whole run. Open square = after the new reference. Each point uses updates with clock bounds at all three sinks.',fontsize=9)
    fig.text(.06,.042,'Our timestamps end at kernel reception. CloudEx uses gateway release deadlines. DBO uses return orders at the exchange.',fontsize=9)
    return fig


def standalone_plot(folder):
    with (folder/'observations.jsonl').open() as stream:
        events = [json.loads(line) for line in stream]
    fig, axes = plt.subplots(2, 1, figsize=(8.8, 5.7), sharex=True, layout='constrained')
    bursts = [e['burst']+1 for e in events]
    for role, color in zip(ROLES, ['#AA4499','#0072B2','#D55E00']):
        values = [[r['forward_mid_ms'] for r in e['samples'] if r['sink']==role and r['status']=='ok']
                  for e in events]
        axes[0].plot(bursts, [median(v) if v else float('nan') for v in values],
                     marker='o', ms=4, color=color, label=role)
    axes[0].legend(loc='center left', bbox_to_anchor=(1,.5), frameon=False)
    axes[0].set_ylabel('Median probe delay (ms)')
    axes[0].set_title('Standalone PICO inversion', loc='left', weight='bold')
    axes[1].plot(bursts, [e['score']['mae_ms'] for e in events], marker='o', ms=4, color='#3C5268')
    axes[1].set_yscale('log')
    axes[1].set_ylabel('Prior forecast MAE (ms, log scale)')
    axes[1].set_xlabel('Probe burst')
    axes[1].set_xticks(bursts)
    for ax in axes:
        ax.grid(axis='y', alpha=.22)
        first = next((e['burst']+1 for e in events if e.get('inversion')), None)
        if first:
            ax.axvline(first-.5, ls='--', color='gray')
    fig.supxlabel('Dashed line marks the router step. Each forecast is scored on subsequent probes.', fontsize=9)
    return fig


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--results', type=Path, default=PICO/'results')
    parser.add_argument('--output', type=Path, default=ROOT/'pico-recovery-figures')
    args = parser.parse_args()
    runs = recordings(args.results)
    if not runs:
        parser.error('No inversion runs found')
    out = args.output
    out.mkdir(parents=True, exist_ok=True)
    write_rows(out/'recovery.csv', [s for s, *_ in runs])
    phases = [dict(run=s['run'], arm=s['arm'], phase=p, sent=v['sent'], delivered=v['complete'],
                   bounded=v['skew_upper_ms']['samples'], p50_ms=v['skew_upper_ms']['p50'],
                   p99_ms=v['skew_upper_ms']['p99'])
              for s,m,_,_ in runs for p,v in m.get('by_send_phase', {}).items()]
    write_rows(out/'arrival-skew.csv', phases)
    pairs = paired_samples(runs)
    if pairs:
        export_first_to_last(pairs, out)
    cdf_stats = []
    for path, arms in pairs.items():
        for arm, (condition, windows) in arms.items():
            for window, group in windows.items():
                values = group['values']
                cdf_stats.append(dict(run=str(path.relative_to(args.results)), condition=condition, arm=arm,
                                      window=window, sent=group['sent'], delivered=group['delivered'],
                                      within_1_ms=sum(x <= 1 for x in values), **distribution(values)))
    write_rows(out/'arrival-cdf-summary.csv', cdf_stats)
    with PdfPages(out/'pico-recovery.pdf') as pdf:
        def export(name, fig):
            if fig is not None:
                fig.savefig(out/(name+'.png'), dpi=170)
                pdf.savefig(fig)
                plt.close(fig)
        if pairs:
            latest = next(reversed(pairs))
            arms = pairs[latest]
            condition = arms['DISCO'][0]
            caption = ('Whole run includes warmup and the delay change. Right panel begins at the first fresh forecast naming sink-1 slowest.\n'
                       'FQ applies zero holds. DISCO uses PICO’s per-receiver holds. At 1 ms, read the percentage of bounded updates within target.\n'
                       + PANEL_LABELS.get(condition, condition).replace('\n',' · '))
            export('arrival-cdf', cdf_page([(arms,'Whole run','Whole run'), (arms,'After recovery','After the new reference is published')],
                                           'How often do all three copies arrive within 1 ms?',caption))
            panels = [(arms, 'Whole run', PANEL_LABELS.get(arms['DISCO'][0],arms['DISCO'][0])) for arms in pairs.values()]
            for i in range(0, len(panels), 4):
                export(f'arrival-cdf-configurations-{1+i//4}', cdf_page(panels[i:i+4], 'How does the probe schedule affect arrival skew?',
                       'One round sends one probe to each sink. PICO targets 100 rounds/s within a batch and publishes a forecast at its end.\n'
                       'Early withdrawal cancels holds when the same held path exceeds the old reference in two consecutive rounds.\n'
                       'In every panel, sink-1 changes once from 15 to 65 ms. Sink-2 and sink-3 stay at 30 and 50 ms. Data keeps flowing.'))
            guide = measurement_guide()
            pdf.savefig(guide)
            plt.close(guide)
            export('alignment-cost', exchange_comparison(latest,arms))
            if read_json(latest/'disco'/'metrics.json').get('change_timing'):
                export('receiver-arrival-trace', receiver_trace(latest,condition))
        export('recovery-time', recovery_plot(runs))
        export('arrival-skew', skew_plot(runs))
        for s,_,folder,_ in runs:
            if s['arm']=='PICO' and s['recovered'] is not None:
                export('standalone-inversion', standalone_plot(folder))
                break
        for s,m,folder,change in reversed(runs):
            if s['arm']=='DISCO' and m.get('change_timing'):
                export('transition', transition_plot(folder,change,m))
                break
    print(f'{len(runs)} inversion records. Figures and CSVs in {out}')


if __name__ == '__main__':
    main()
