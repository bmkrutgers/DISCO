"""Build PSSS-style figures from verified live arms. Preserve all offered updates."""
import argparse
from collections import defaultdict
import csv
import json
from pathlib import Path
from statistics import median
import time

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import numpy as np

from analyze_saglu import read_rows
from saglu_matrix import CASES


from experiments.layout import ROOT
METHODS = ('D','saglu-app-ping')
LABELS = ('DISCO + PICO','SAGLU emulation')
COLORS = ('#007977','#ae4e23')


def write(path, rows):
    if rows:
        with path.open('w',newline='',encoding='utf-8') as f:
            w = csv.DictWriter(f,rows[0])
            w.writeheader()
            w.writerows(rows)


def load(arm):
    run = json.loads((arm/'run.json').read_text())
    change = run['change_source_ns']
    sockets = list(read_rows(arm/'socket-access.csv'))
    offers = [r for r in read_rows(arm/'manifest.csv') if r['receiver']=='0']
    if [r['message_id'] for r in offers] != [r['message_id'] for r in sockets]:
        raise ValueError(f'Offer mismatch in {arm}')
    rtt = defaultdict(list)
    for r in read_rows(arm/'receipts.csv'):
        if r['status']=='received':
            rtt[int(r['receiver'])].append(float(r['feedback_rtt_us'])/1000)
    n = len(run['roles'])
    pings = [median(rtt[i]) for i in range(n) if rtt[i]]
    g = np.array([float(r['gap_high_ms'] or 'nan') for r in sockets])
    d = np.array([float(r['completion_high_ms'] or 'nan') for r in sockets])
    times = np.array([int(r['created_mono_ns']) for r in offers],dtype=np.int64)
    timing = run.get('scheduled_probe_timing',{})
    probes = (20*timing.get('egress_count',0)+28*timing.get('replies',0))/len(offers)
    tcp = arm.parent/'tcp.json'
    summary = dict(receivers=n,offered=len(g),bounded=int(np.isfinite(g).sum()),
                   delivered_all=sum(int(r['receivers'])==n for r in sockets),
                   within1=int((g<=1).sum()),within2=int((g<=2).sum()),
                   within1_deadline40=int(((g<=1)&(d<=40)).sum()),
                   within2_deadline40=int(((g<=2)&(d<=40)).sum()),deadline40=int((d<=40).sum()),
                   rtt_spread_ms=max(pings)-min(pings) if len(pings)==n else None,
                   sender_cpu_pct=100*change['sender_cpu_seconds']/change['sender_elapsed_seconds'],
                   probe_payload_bytes_per_offer=probes,
                   achieved_tcp_mbps=json.loads(tcp.read_text())['achieved_mbps'] if tcp.exists() else None)
    aligned = []
    for step in change.get('suite_steps',[]):
        aligned.append((step['before_ns'],step['after_ns']))
    return summary,g,d,times,np.array([int(r['planned_hold_us'])/1000 for r in offers]),aligned


def render(folder):
    plt.rcParams.update({'font.size':9,'axes.spines.top':False,'axes.spines.right':False,
                         'pdf.fonttype':42,'figure.dpi':110,'savefig.dpi':160})
    jobs = json.loads((folder/'jobs.json').read_text())
    grouped = defaultdict(list)
    rows,changes,status = [],[],[]
    for case in CASES:
        job = jobs[case]
        root = ROOT/'results'/('live-'+job)
        statefile = root/'campaign.json'
        state = json.loads(statefile.read_text()) if statefile.exists() else {}
        complete = state.get('completed',[])
        status.append(dict(case=case,job=job,status=state.get('status','queued'),verified_arms=len(complete)))
        for name in complete:
            _,rep,method = name.split('-',2)
            info,g,d,t,h,steps = load(root/name/'arm')
            row = dict(case=case,method=method,repeat=int(rep),**info)
            rows.append(row)
            grouped[case,method].append((row,g,d,t,h,steps))
            phases=CASES[case]['phases']
            changes_applied=[(i+1,lo,hi) for i,(lo,hi) in enumerate(steps) if phases[i]!=phases[i+1]]
            for i,(seq,lo,hi) in enumerate(changes_applied):
                end = changes_applied[i+1][1] if i+1<len(changes_applied) else float('inf')
                where = np.where((t>hi)&(t<end))[0]
                for gap in (1,2):
                    recovered = None
                    for a,b,c in zip(where,where[1:],where[2:]):
                        if np.all((g[a:c+1]<=gap)&(d[a:c+1]<=40)) and t[c]+d[c]*1e6<end:
                            recovered = (t[c]-lo)/1e6+d[c]
                            break
                    changes.append(dict(case=case,method=method,repeat=rep,step=seq,gap_ms=gap,
                                        router_bracket_ms=(hi-lo)/1e6,three_successes_by_ms=recovered))
    write(folder/'status.csv',status)
    write(folder/'repeats.csv',rows)
    write(folder/'changes.csv',changes)
    if not rows:
        return
    def save(fig,name):
        fig.savefig(folder/(name+'.png'),bbox_inches='tight')
        fig.savefig(folder/(name+'.pdf'),bbox_inches='tight')
        plt.close(fig)
    cases = [k for k in CASES if any(grouped.get((k,m)) for m in METHODS)]
    pooled=[]
    for case in cases:
        for m in METHODS:
            data=grouped.get((case,m),[])
            if not data:
                continue
            g=np.concatenate([v[1] for v in data])
            good=g[np.isfinite(g)]
            base=dict(case=case,method=m,repeats=len(data))
            for key in ('offered','bounded','delivered_all','within1','within2','within1_deadline40','within2_deadline40','deadline40'):
                base[key]=sum(v[0][key] for v in data)
            for p in (50,95,99):
                base[f'gap_p{p}_ms']=float(np.percentile(good,p)) if len(good) else None
            pooled.append(base)
    write(folder/'summary.csv',pooled)
    step_cases=[k for k in CASES if any(r['case']==k for r in changes)]
    if step_cases:
        fig,axs=plt.subplots(1,len(step_cases),figsize=(3.5*len(step_cases),3.3),sharey=True,layout='constrained')
        for ax,k in zip(np.atleast_1d(axs),step_cases):
            for m,c,l in zip(METHODS,COLORS,LABELS):
                sample=[r['three_successes_by_ms'] for r in changes if r['case']==k and r['method']==m and r['gap_ms']==1]
                if sample:
                    limit=1000*CASES[k]['interval']
                    hits=sorted(v for v in sample if v is not None and v<=limit)
                    ax.step([0,*hits,limit],[0,*[100*i/len(sample) for i in range(1,len(hits)+1)],100*len(hits)/len(sample)],
                            where='post',color=c,label=l)
            ax.set(title=k,xlabel='Time after change (ms)',ylim=(-2,103))
            ax.grid(alpha=.2)
        np.atleast_1d(axs)[0].set_ylabel('Changes with 3 joint successes (%)')
        np.atleast_1d(axs)[0].legend()
        save(fig,'recovery')
    fig,axs=plt.subplots(1,3,figsize=(11,max(3,.36*len(cases)+1.3)),sharey=True,layout='constrained')
    for ax,(key,title) in zip(axs,[('within1_deadline40','Gap ≤1 ms and deadline'),
                                   ('within2_deadline40','Gap ≤2 ms and deadline'),('deadline40','40 ms deadline alone')]):
        for j,(m,col) in enumerate(zip(METHODS,COLORS)):
            for i,case in enumerate(cases):
                data=[r for r in pooled if r['case']==case and r['method']==m]
                if data:
                    r=data[0]
                    y=i+(j-.5)*.31
                    ax.barh(y,100*r[key]/r['offered'],height=.28,color=col)
                    for trial,*_ in grouped[case,m]:
                        ax.plot(100*trial[key]/trial['offered'],y,'|',color='black',ms=4)
        ax.set(xlim=(-1,102),title=title,xlabel='Confirmed (% of all offers)')
        ax.grid(axis='x',alpha=.18)
    axs[0].set_yticks(range(len(cases)),cases)
    axs[0].invert_yaxis()
    from matplotlib.patches import Patch
    axs[0].legend(handles=[Patch(color=c,label=l) for c,l in zip(COLORS,LABELS)],loc='upper left',bbox_to_anchor=(0,1.19),ncol=2)
    save(fig,'deadlines')
    def trends(keys,fields,titles,name):
        keys=[case for case in keys if case in cases]
        if not keys:
            return
        fig,axes=plt.subplots(1,len(fields),figsize=(4.3*len(fields),3.6),layout='constrained')
        for ax,field,title in zip(np.atleast_1d(axes),fields,titles):
            for m,c,l in zip(METHODS,COLORS,LABELS):
                med=[]
                for i,k in enumerate(keys):
                    ys=[(np.nanmedian(v[1]) if field=='gap' else v[0][field]) for v in grouped.get((k,m),[])]
                    ys=[y for y in ys if y is not None and np.isfinite(y)]
                    ax.scatter([i]*len(ys),ys,s=10,color=c,alpha=.6)
                    med.append(median(ys) if ys else np.nan)
                ax.plot(range(len(keys)),med,'o-',label=l,color=c,ms=4)
            ax.set_xticks(range(len(keys)),[k.split('-')[-1] if k!='equal' else '0' for k in keys])
            ax.set(xlabel='Receiver count' if name=='scale' else 'Forward delay gap (ms)',ylabel=title)
            ax.grid(alpha=.18)
        axes[0].legend()
        save(fig,name)
    trends(['equal','gap-10','gap-20','gap-30','gap-40'],['gap','rtt_spread_ms'],
           ['Median first-read gap bound (ms)','Spread of median player RTTs (ms)'],'static-sweep')
    trends([f'scale-{n}' for n in (2,4,8,16)],['gap','sender_cpu_pct','probe_payload_bytes_per_offer'],
           ['Median first-read gap bound (ms)','Sender process CPU (% of one core)','Probe payload (bytes per update)'],'scale')
    for group,name in [(['jitter-1','jitter-5','loss-1pct','tcp-50','tcp-150'],'stress-cdf'),
                       (['forward-inversion','return-only','sawtooth','cosine'],'dynamic-cdf')]:
        active=[k for k in group if k in cases]
        if not active:
            continue
        fig,axs=plt.subplots(1,len(active),figsize=(3.2*len(active),3.3),sharey=True,layout='constrained')
        for ax,k in zip(np.atleast_1d(axs),active):
            for m,c,l in zip(METHODS,COLORS,LABELS):
                data=grouped.get((k,m),[])
                if data:
                    g=np.concatenate([v[1] for v in data])
                    xs=np.sort(g[np.isfinite(g)])
                    ax.step(xs,100*np.arange(1,len(xs)+1)/len(g),where='post',color=c,label=l)
            ax.set(xscale='symlog',xlabel='First-read gap bound (ms)',title=k,ylim=(0,102))
            ax.grid(alpha=.2)
        np.atleast_1d(axs)[0].set_ylabel('Confirmed cumulative % of offers')
        np.atleast_1d(axs)[0].legend()
        save(fig,name)
    for k in ['forward-inversion','return-only','sawtooth','cosine']:
        if not all(grouped.get((k,m)) for m in METHODS):
            continue
        fig,axs=plt.subplots(3,1,figsize=(8.2,6),sharex=True,layout='constrained')
        for j,(m,c,l) in enumerate(zip(METHODS,COLORS,LABELS)):
            _,g,_,t,h,steps=grouped[k,m][0]
            seconds=(t-t[0])/1e9
            axs[1].step(seconds,h,where='post',label=l,color=c)
            axs[2].plot(seconds,g,'.',ms=2.6,label=l,color=c)
            phase=CASES[k]['phases']
            if j==0:
                starts=[0,*[(hi-t[0])/1e9 for _,hi in steps],seconds[-1]]
                for direction,color,style in [(0,'#355c95','-'),(1,'#75619b','--')]:
                    y=[v[direction][1]-v[direction][0] for v in phase]
                    axs[0].step(starts,y+[y[-1]],where='post',linestyle=style,color=color,
                                label='Configured forward' if direction==0 else 'Configured return')
                observed=ROOT/'results'/('live-'+jobs[k])/'rep-1-D'/'arm'/'observations.jsonl'
                points=[]
                with observed.open() as f:
                    for line in f:
                        e=json.loads(line)
                        forecast=e.get('forecast') or {}
                        delays=forecast.get('delay_ns')
                        if delays and t[0]<=e['published_source_ns']<=t[-1]:
                            points.append(((e['published_source_ns']-t[0])/1e9,(delays['sink-16']-delays['sink-1'])/1e6))
                if points:
                    axs[0].plot(*zip(*points),'.',ms=1.7,color=COLORS[0],label='PICO forward estimate')
        for ax,y in zip(axs,['B minus A delay (ms)','Hold for A (ms)','First-read gap bound (ms)']):
            ax.set_ylabel(y)
            ax.grid(alpha=.18)
        axs[0].legend(ncol=4)
        axs[1].legend(ncol=2)
        axs[-1].set_xlabel('Time since first measured offer (s), repeat 1')
        save(fig,k+'-timeline')
    load_cases=[k for k in ('equal-rtt','tcp-50','tcp-150') if k in cases]
    if any(k.startswith('tcp-') for k in load_cases):
        fig,axs=plt.subplots(1,2,figsize=(9,3.5),layout='constrained')
        for m,c,l in zip(METHODS,COLORS,LABELS):
            points=[]
            for k in load_cases:
                for r,*_ in grouped.get((k,m),[]):
                    x=r['achieved_tcp_mbps'] or 0
                    y=100*r['within1_deadline40']/r['offered']
                    points.append((x,y))
                    axs[1].scatter(int(k.split('-')[-1]) if k.startswith('tcp-') else 0,x,color=c,s=18)
            if points:
                x,y=zip(*points)
                axs[0].scatter(x,y,color=c,s=23,label=l)
        axs[0].set(xlabel='Measured competing TCP throughput (Mb/s)',ylabel='Confirmed 1 ms + 40 ms (%)',ylim=(-3,103))
        axs[1].set(xlabel='Offered TCP load (Mb/s)',ylabel='Measured TCP throughput (Mb/s)')
        axs[0].legend()
        for ax in axs:
            ax.grid(alpha=.2)
        save(fig,'tcp-load')
    lines=['# DISCO and SAGLU live comparison','',
           f'{len(rows)} verified arms across {len(CASES)} scheduled conditions. Each condition has two methods, three paired repeats and 300 offers per arm.','',
           '| Condition | Method | Repeats | Offered | Bounded | ≤1 ms + 40 ms | ≤2 ms + 40 ms | 40 ms alone | Median gap (ms) |',
           '|---|---|---:|---:|---:|---:|---:|---:|---:|']
    for r in pooled:
        label=LABELS[METHODS.index(r['method'])]
        gap=r['gap_p50_ms']
        shown=f'{gap:.3f}' if gap is not None else '—'
        lines.append(f"| {r['case']} | {label} | {r['repeats']} | {r['offered']} | {r['bounded']} | {r['within1_deadline40']} | {r['within2_deadline40']} | {r['deadline40']} | {shown} |")
    lines.extend(['','## Reading the results','',
        'The gap is the upper clock bound on the time between the first and last receiver socket reads. Completion runs from update creation to the last read. All offers count, including skipped, missing and clock-unbounded updates. Median and tail gaps use bounded updates. The CDF denominator is all offers.',
        '', 'Every method uses the same seeded application schedule within a pair. SAGLU uses application pings and stock Linux netem with a five-second poll. Its 16-sample ping window, accounting for installed delay and outbound shaping are Linux emulation choices. DISCO uses PICO and its own sender queue. The CPU figure includes source-process threads, source-side scoring instrumentation and terminated child processes over the measured sender call and feedback drain. It excludes work charged elsewhere in the kernel. Probe bytes count the extra data-path request/reply payload associated with measured offers. They exclude protocol headers, management traffic and ordinary application acknowledgments.',
        '', 'Step times use source-side request and router acknowledgment brackets. Configured delays come from the case and router logs. Recovery ends at the last read of the third consecutive successful update before the next change. A blank recovery time means that streak was unconfirmed.',
        '', 'The TCP cases shape the affected forward branch at 100 Mb/s. The load figure uses measured competing TCP throughput. The 40 ms static-gap case has a 45 ms slow forward path. Its completion deadline is infeasible by construction.'])
    if (folder/'tcp-start-before-setup-jobs.json').exists():
        lines.extend(['','## Competing TCP throughput','',
            'The primary TCP jobs start the competing workload after receiver and sender setup. Each source waits for a traffic-ready signal immediately before the 100-update warmup. This keeps SAGLU polling through warmup and measurement. Independent TCP sessions can still give different achieved rates. Read the following measurements together with the offered-load comparisons. The earlier runs, which started TCP before receiver setup, are listed in tcp-start-before-setup-jobs.json and excluded from the primary tables.',
            '', '| Offered Mb/s | Repeat | DISCO measured Mb/s | SAGLU measured Mb/s |',
            '|---:|---:|---:|---:|'])
        for k in ('tcp-50','tcp-150'):
            for rep in range(1,4):
                rates=[next((r['achieved_tcp_mbps'] for r in rows if r['case']==k and r['repeat']==rep and r['method']==m),None) for m in METHODS]
                if all(v is not None for v in rates):
                    lines.append(f"| {CASES[k]['cross']} | {rep} | {rates[0]:.1f} | {rates[1]:.1f} |")
    report = folder/'report.md'
    if report.exists() and '<!-- Authored experiment report -->' in report.read_text(encoding='utf-8'):
        report = folder/'run-summary.md'
    report.write_text('\n'.join(lines)+'\n',encoding='utf-8')
    if all(s['status']=='complete' for s in status):
        from pypdf import PdfWriter
        pages=[('deadlines','Synchronization and deadlines'),('static-sweep','Static delay sweep'),
               ('forward-inversion-timeline','Forward inversion'),('return-only-timeline','Return path only'),
               ('sawtooth-timeline','Sawtooth delay'),('cosine-timeline','Cosine delay'),
               ('dynamic-cdf','Dynamic delay distributions'),('recovery','Recovery after a change'),
               ('stress-cdf','Jitter, loss and competing traffic'),('tcp-load','Achieved TCP load'),
               ('scale','Receiver scaling and sender cost')]
        writer=PdfWriter()
        for stem,title in pages:
            writer.append(folder/(stem+'.pdf'),outline_item=title)
        writer.add_metadata({'/Title':'DISCO and SAGLU on Emulab','/Subject':'First socket reads, deadlines, stress and scale'})
        writer.write(folder/'DISCO-SAGLU-figures.pdf')
        writer.close()


def follow(folder):
    previous=None
    while True:
        jobs=json.loads((folder/'jobs.json').read_text())
        states=[]
        for job in jobs.values():
            queue=ROOT/'experiment-queue'/job/'state.json'
            states.append(json.loads(queue.read_text())['status'] if queue.exists() else 'queued')
        snapshot=(tuple(jobs.values()),tuple(states))
        if previous!=snapshot:
            render(folder)
            previous=snapshot
        if all(s in ('complete','failed','partial','interrupted') for s in states):
            return
        time.sleep(15)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('folder',type=Path)
    parser.add_argument('--follow',action='store_true')
    args=parser.parse_args()
    (follow if args.follow else render)(args.folder)
