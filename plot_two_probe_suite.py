"""Plot the completed 16-sink DISCO and CloudEx-style two-probe comparison."""
import argparse
from bisect import bisect_right
from collections import defaultdict
import csv
import json
from pathlib import Path
from zipfile import ZipFile, ZIP_DEFLATED

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.backends.backend_pdf import PdfPages
from matplotlib.lines import Line2D
import numpy as np

from pico_access_metrics import deadline_counts
from run_two_probe_suite import ARMS, check_complete


CONDITIONS = ('static-10ms', 'repeated-path-change')
TITLES = ('Stable paths', 'Changing paths')
COLORS = ('#00795d', '#2269a3')
LABELS = ('Two-probe DISCO', 'CloudEx-style release')
ACCESS = ('honest_callback', 'sink-1_socket')


def records(path):
    with path.open(newline='') as stream:
        yield from csv.DictReader(stream)


def key(row):
    return row['coflow_id'], row['message_id']


def load(stable):
    suite = stable/'all-conditions'
    summary = {(r['condition'],r['arm'],int(r['repeat']),r['access']):r
               for r in records(suite/'access-15-25ms-by-repeat.csv')}
    totals, phase, recovery = {}, {}, defaultdict(list)
    gaps, latencies, leads = defaultdict(list), defaultdict(list), defaultdict(list)
    loads, probes = {}, {}
    for ci, folder in enumerate((stable, suite/'changing-paths')):
        cond = CONDITIONS[ci]
        check_complete(folder, bool(ci))
        for arm in ARMS:
            for rep in (1,2,3):
                p = folder/f'rep-{rep:02d}'/arm
                run = cond, arm, rep
                created = {key(r):int(r['created_mono_ns']) for r in records(p/'manifest.csv') if r['receiver']=='0'}
                for access, filename in zip(ACCESS, ('application-access.csv','sink-1-access.csv')):
                    rows = list(records(p/filename))
                    counts = deadline_counts(rows)
                    reported = summary[(*run,access)]
                    if (len(rows) != 5000 or {key(r) for r in rows} != created.keys()
                            or any(int(reported[k]) != counts[k] for k in
                                   ('bounded','aligned','timely_15ms','timely_25ms','joint_15ms','joint_25ms'))):
                        raise ValueError(f'Access summary mismatch in {p/filename}')
                    totals[(*run,access)] = counts
                    if access == ACCESS[0]:
                        honest = sorted(rows, key=lambda r:created[key(r)])
                        for r in honest:
                            if r['status']=='bounded':
                                gaps[cond,arm].append(float(r['gap_high_ms']))
                                latencies[cond,arm].append(float(r['completion_high_ms']))
                if arm == ARMS[1]:
                    seen = {}
                    for r in records(p/'client0.csv'):
                        k = key(r)
                        if k in created and int(r['target_sink_ns']):
                            lead = (int(r['target_sink_ns'])-int(r['payload_visible_mono_ns']))/1e6
                            seen[k] = max(lead, seen.get(k, lead))
                    leads[cond].extend(seen.values())
                loads[run] = json.loads((p/'cross-traffic.json').read_text())['achieved_mbps']
                cadence = list(records(p/'probe-cadence.csv'))
                if len(cadence) != 16:
                    raise ValueError(f'Incomplete probe cadence in {p}')
                probes[run] = np.mean([float(r['attempts_per_second']) for r in cadence])
                if ci:
                    markers = json.loads((p/'path-changes.json').read_text())
                    if len(markers) != 39:
                        raise ValueError(f'Expected 39 changes in {p}')
                    recovery[arm,'kernel'].extend(m['recovery_high_ms'] for m in markers)
                    highs = [m['after_ns'] for m in markers]
                    groups = defaultdict(list)
                    for r in honest:
                        t = created[key(r)]
                        i = bisect_right(highs,t)
                        if i < len(markers) and t >= markers[i]['before_ns']:
                            continue
                        groups[i].append(r)
                    for delay in (0,20):
                        phase[(*run,delay)] = deadline_counts(r for i, group in groups.items()
                            if (markers[i-1]['sink1_ms'] if i else 0)==delay for r in group)
                    # First update of ten consecutive bounded application accesses after a change.
                    for i,m in enumerate(markers,1):
                        streak = []
                        end = markers[i]['before_ns'] if i < len(markers) else float('inf')
                        observed = None
                        for r in groups[i]:
                            if r['status']=='bounded' and float(r['gap_high_ms']) <= 1:
                                last = created[key(r)] + round(float(r['completion_high_ms'])*1e6)
                                if last < end:
                                    streak.append(last)
                                    if len(streak)==10:
                                        observed = (streak[0]-m['before_ns'])/1e6
                                        break
                                    continue
                            streak.clear()
                        recovery[arm,'application'].append(observed)
    return totals, phase, recovery, gaps, latencies, leads, loads, probes


def page(title, subtitle):
    fig, axs = plt.subplots(1,2,figsize=(9.2,4.9))
    fig.subplots_adjust(left=.085,right=.97,bottom=.255,top=.73,wspace=.29)
    fig.text(.064,.93,title,fontsize=17,weight='bold',color='#192e38')
    fig.text(.064,.865,subtitle,fontsize=9.7,color='#445863')
    for ax in axs:
        ax.spines[['right','top']].set_visible(False)
        ax.grid(axis='y',color='#dfe5e7',lw=.7)
        ax.set_axisbelow(True)
    return fig, axs


def method_legend(fig):
    handles = [Line2D([],[],lw=4,color=c,label=n) for c,n in zip(COLORS,LABELS)]
    fig.legend(handles=handles,loc='lower center',bbox_to_anchor=(.5,.086),ncol=2,frameon=False)


def percentage_axis(ax, title):
    ax.set(title=title,ylim=(0,112),yticks=range(0,101,20),ylabel='Offered updates (%)')


def rate_plot(title, subtitle, totals, items, note=None):
    fig, axs = page(title,subtitle)
    for cond, display, ax in zip(CONDITIONS,TITLES,axs):
        for j,arm in enumerate(ARMS):
            for k,(tick,access,field) in enumerate(items):
                reps = [totals[cond,arm,r,access] for r in (1,2,3)]
                pct = [100*v[field]/v['offered'] for v in reps]
                pooled = 100*sum(v[field] for v in reps)/sum(v['offered'] for v in reps)
                x = k + (j-.5)*.36
                ax.bar(x,pooled,width=.31,color=COLORS[j],zorder=2)
                ax.vlines(x,min(pct),max(pct),colors='#172b32',lw=1.25,zorder=3)
                ax.scatter([x]*3,pct,s=9,color='white',edgecolors='#172b32',lw=.65,zorder=4)
                ax.text(x,max(pct)+3,f'{pooled:.1f}',ha='center',fontsize=8.5)
        ax.set_xticks(range(len(items)),[i[0] for i in items])
        ax.set_xlim(-.5,len(items)-.5)
        percentage_axis(ax,display)
    method_legend(fig)
    fig.text(.064,.043,note or 'Bars pool 15,000 offered updates per method and condition. Dots show the three individual repeats.',fontsize=8.4)
    return fig


def cdf(ax,values,total,color,label,end,style='-'):
    values=np.sort([v for v in values if v is not None])
    shown=values[values<=end]
    ax.step(np.r_[0,shown,end],np.r_[0,np.arange(1,len(shown)+1),len(shown)]*100/total,
            where='post',color=color,lw=2,ls=style,label=label)


def distribution_plot(gaps,latencies):
    fig,axs=page('Distribution of application access times','Normal callbacks across all 16 sinks. Solid lines show stable paths and dashed lines show changing paths.')
    for ax,series,end,title,ticks in zip(axs,(gaps,latencies),(5,35),
            ('First-to-last access gap','Creation to last access'),((1,),(15,25))):
        for ci,cond in enumerate(CONDITIONS):
            for j,arm in enumerate(ARMS):
                cdf(ax,series[cond,arm],15000,COLORS[j],LABELS[j],end,('--' if ci else '-'))
        for t in ticks:
            ax.axvline(t,color='#5a6770',lw=.8,ls=':')
        ax.set(title=title,xlim=(0,end),ylim=(-2,103),xlabel='Upper time bound (ms)',ylabel='Offered updates at or below time (%)')
    method_legend(fig)
    fig.text(.064,.043,'Cumulative percentages use every offered update. Unbounded and undelivered updates contribute no successes.',fontsize=8.3)
    return fig


def lead_plot(leads):
    fig,axs=page('How early could sink-1 read the payload?','CloudEx-style receiver-controlled release. Lead is the scheduled release time minus the actual socket-read time.')
    for ax,cond,title in zip(axs,CONDITIONS,TITLES):
        v=np.sort(leads[cond])
        ax.step(v,100*np.arange(1,len(v)+1)/len(v),where='post',color=COLORS[1],lw=2)
        ax.axvline(0,color='#616770',lw=.9,ls=':')
        ax.axvline(np.median(v),color=COLORS[1],lw=1,ls='--')
        ax.set(title=title,xlabel='Lead before assigned release (ms)',ylabel='Cumulative updates (%)',ylim=(-2,103))
        ax.text(.03,.94,f'Median {np.median(v):.2f} ms\n{100*np.mean(v>1):.2f}% more than 1 ms early',
                va='top',transform=ax.transAxes,fontsize=9,bbox=dict(fc='white',ec='none',alpha=.92))
    limits=min(min(v) for v in leads.values()),max(max(v) for v in leads.values())
    for ax in axs: ax.set_xlim(min(-1,limits[0])-1,limits[1]+1)
    fig.text(.064,.084,'Positive values indicate early access. Negative values indicate that the socket read occurred after the release target.',fontsize=8.5)
    fig.text(.064,.043,'Each panel uses measured offers with a socket read and assigned release time (stable %d, changing %d).'
             %(len(leads[CONDITIONS[0]]),len(leads[CONDITIONS[1]])),fontsize=8.5)
    return fig


def recovery_plot(recovery):
    fig,axs=page('Recovery after the slowest path changes','Sink-1 alternated between 0 and 20 ms of added delay every 5 s. Sink-16 stayed at 10 ms.')
    for ax,point,title in zip(axs,('kernel','application'),('Kernel arrival alignment','Application callback alignment')):
        for j,arm in enumerate(ARMS):
            values=recovery[arm,point]
            valid=[v for v in values if v is not None]
            label=f'{LABELS[j]}   {len(valid)}/{len(values)}'
            cdf(ax,valid,len(values),COLORS[j],label,5000)
        ax.set(title=title,xlabel='Recovery time upper bound (ms)',ylabel='Changes recovered (%)',
               ylim=(-3,106),xlim=(0,5000))
        ax.legend(loc='center right',fontsize=8,frameon=True)
    fig.text(.064,.088,'Recovery time ends at the first update of a ten-update streak aligned within 1 ms at all 16 sinks.',fontsize=8.5)
    fig.text(.064,.043,'Each curve uses all 117 changes. Kernel arrival and application callback are scored separately.',fontsize=8.5)
    return fig


def phase_plot(phase):
    fig,axs=page('Deadline success by path delay','Changing paths. Each update is assigned to the sink-1 delay in effect when the sender created it.')
    for ax,delay in zip(axs,(0,20)):
        for j,arm in enumerate(ARMS):
            for i,t in enumerate((15,25)):
                reps=[phase[CONDITIONS[1],arm,r,delay] for r in (1,2,3)]
                f=f'timely_{t}ms'
                value=100*sum(a[f] for a in reps)/sum(a['offered'] for a in reps)
                x=i+(j-.5)*.36
                ax.bar(x,value,.32,color=COLORS[j])
                ax.text(x,value+2,f'{value:.1f}',ha='center',fontsize=9)
        percentage_axis(ax,f'Sink-1 added delay: {delay} ms')
        ax.set_xticks([0,1],['15 ms deadline','25 ms deadline'])
        ax.set_xlim(-.5,1.5)
    method_legend(fig)
    fig.text(.064,.043,'Denominators include every offer definitely outside the router change brackets in each phase.',fontsize=8.5)
    return fig


def audit_plot(suite):
    data=list(records(suite/'false-claims-by-repeat.csv'))
    fig,axs=page('Audit of synthetic path-delay claims','Replay of recorded PICO evidence. Sink-1 and sink-16 claims were swapped. Sink-2 supplied the honest control.')
    for ax,cond,title in zip(axs,CONDITIONS,TITLES):
        rows=[r for r in data if r['condition']==cond]
        for k,(count,passed) in enumerate([('swap_count','swap_flagged'),('control_count','control_accepted')]):
            n=sum(int(r[count]) for r in rows)
            ok=sum(int(r[passed]) for r in rows)
            ax.bar(k,100*ok/n,.52,color=('#485565','#82929a')[k])
            ax.text(k,100*ok/n+3,f'{ok:,}/{n:,}',ha='center',fontsize=9)
        ax.set(title=title,ylim=(0,115),yticks=range(0,101,20),ylabel='Eligible claims (%)',xlim=(-.6,1.6))
        ax.set_xticks([0,1],['Swaps flagged','Controls accepted'])
    missing={cond:sum(int(r['ineligible_rounds']) for r in data if r['condition']==cond) for cond in CONDITIONS}
    fig.text(.064,.085,'Counts pool both methods and all repeats. Verdicts use eligible rounds with usable observations from all three sinks.',fontsize=8.4)
    fig.text(.064,.043,'Ineligible sampled rounds: %d stable, %d changing.'%(missing[CONDITIONS[0]],missing[CONDITIONS[1]]),fontsize=8.4)
    return fig


def load_plot(loads,probes):
    fig,axs=page('Cross traffic and probe cadence','Each point represents one repeat. Solid lines show stable paths and dashed lines show changing paths.')
    for ax,series,title,ylabel in zip(axs,(loads,probes),('Achieved TCP cross traffic','Observed probe rate'),
                                     ('Throughput (Mbps)','Attempts per sink per second')):
        for ci,cond in enumerate(CONDITIONS):
            for j,arm in enumerate(ARMS):
                x=np.arange(1,4)+(ci*2+j-1.5)*.045
                ax.plot(x,[series[cond,arm,i] for i in (1,2,3)],color=COLORS[j],ls=('--' if ci else '-'),
                        marker=('s' if ci else 'o'),ms=4)
        ax.set(title=title,xlabel='Repeat',ylabel=ylabel,xticks=[1,2,3],xlim=(.7,3.3),ylim=(0,None))
    axs[0].axhline(100,ls=':',lw=1,color='#65717a')
    method_legend(fig)
    fig.text(.064,.043,'TCP offered load was 100 Mbps. DISCO used 100 Hz within each probe pair. Observed rates average over the capture.',fontsize=8.3)
    return fig


def change_trace(folder):
    fig,(path_ax,access_ax)=plt.subplots(2,1,sharex=True,figsize=(9.2,4.9),
                                         gridspec_kw={'height_ratios':[1,2]})
    fig.subplots_adjust(left=.105,right=.97,bottom=.24,top=.78,hspace=.22)
    fig.text(.064,.93,'Application alignment through 39 path changes',fontsize=17,weight='bold',color='#192e38')
    fig.text(.064,.865,'Repeat 1, full measurement interval. Each method is aligned to its own first offered update.',
             fontsize=9.7,color='#445863')
    for j,arm in enumerate(ARMS):
        p=folder/'rep-01'/arm
        times={key(r):int(r['created_mono_ns']) for r in records(p/'manifest.csv') if r['receiver']=='0'}
        start=min(times.values())
        markers=json.loads((p/'path-changes.json').read_text())
        step_times=[(m['after_ns']-start)/1e9 for m in markers]
        path_ax.step([0,*step_times,200],[0,*[m['sink1_ms'] for m in markers],markers[-1]['sink1_ms']],
                     where='post',color=COLORS[j],ls=('--' if j else '-'),lw=1.1)
        bins=defaultdict(list)
        for r in records(p/'application-access.csv'):
            bins[(times[key(r)]-start)//1_000_000_000].append(r)
        x,y=[],[]
        for second,batch in sorted(bins.items()):
            counts=deadline_counts(batch)
            x.append(second+.5)
            y.append(100*counts['aligned']/counts['offered'])
        access_ax.plot(x,y,color=COLORS[j],lw=1.05)
    path_ax.set(ylabel='Sink-1 added\ndelay (ms)',yticks=[0,20],ylim=(-3,23))
    access_ax.set(xlabel='Time since first offer (s)',ylabel='Aligned within 1 ms (%)',
                  ylim=(-4,105),yticks=[0,25,50,75,100],xlim=(0,200))
    for ax in (path_ax,access_ax):
        ax.spines[['right','top']].set_visible(False)
        ax.grid(axis='y',color='#dfe5e7',lw=.7)
        ax.set_axisbelow(True)
    method_legend(fig)
    fig.text(.064,.043,'Bottom panel counts all offered updates per one-second bin. The top traces overlap because both runs used the same schedule.',fontsize=8.2)
    return fig


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('stable',type=Path)
    args=parser.parse_args()
    suite=args.stable/'all-conditions'
    data=load(args.stable)
    totals,phase,recovery,gaps,latencies,leads,loads,probes=data
    plt.rcParams.update({'font.size':9,'axes.titlesize':11,'axes.titleweight':'bold','axes.titlepad':9,
                         'font.family':'DejaVu Sans','pdf.fonttype':42,'svg.fonttype':'none'})
    normal,early=ACCESS
    pages=[
        ('01-alignment',rate_plot('Application synchronization within 1 ms','Each update was sent to 16 sinks at a 40 ms application interval.',totals,[('Normal callback',normal,'aligned'),('Sink-1 reads early',early,'aligned')])),
        ('02-deadlines',rate_plot('Application deadline success','Time runs from update creation to the last of 16 normal application callbacks.',totals,[('15 ms deadline',normal,'timely_15ms'),('25 ms deadline',normal,'timely_25ms')])),
        ('03-joint-targets',rate_plot('Updates meeting both alignment and deadline','All 16 normal callbacks must be within 1 ms of one another and within the specified deadline.',totals,[('15 ms deadline',normal,'joint_15ms'),('25 ms deadline',normal,'joint_25ms')])),
        ('04-early-access',rate_plot('Joint success when one sink can read early','Sink-1 uses its measured socket-read time. The other 15 sinks retain their normal callback times.',totals,[('15 ms deadline',early,'joint_15ms'),('25 ms deadline',early,'joint_25ms')])),
        ('05-access-distributions',distribution_plot(gaps,latencies)),
        ('06-socket-read-lead',lead_plot(leads)),
        ('07-path-recovery',recovery_plot(recovery)),
        ('08-delay-phases',phase_plot(phase)),
        ('09-claim-audit',audit_plot(suite)),
        ('10-load-and-probes',load_plot(loads,probes)),
        ('11-path-change-trace',change_trace(suite/'changing-paths'))]
    out=suite/'figures'
    out.mkdir(exist_ok=True)
    with PdfPages(out/'DISCO-two-probe-results.pdf') as pdf, ZipFile(out/'individual-figures.zip','w',ZIP_DEFLATED) as archive:
        for name,fig in pages:
            pdf.savefig(fig)
            fig.savefig(out/(name+'.svg'))
            archive.write(out/(name+'.svg'),name+'.svg')
            plt.close(fig)
    for (arm,point), values in recovery.items():
        valid=[v for v in values if v is not None]
        print(arm,point,len(valid),len(values),'median ms',np.median(valid) if valid else None)
    print(out.resolve())


if __name__=='__main__':
    main()
