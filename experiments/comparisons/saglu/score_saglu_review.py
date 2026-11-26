"""Score only restored, complete review campaigns. Every offered update counts."""
import csv
import json
from pathlib import Path
from statistics import median

from saglu_matrix import CASES, REVIEW_CASES


from experiments.layout import ROOT
ARCHIVE = ROOT/'evaluation'/'saglu-suite-20261126-021403'
OUTPUT = ROOT/'evaluation'/'saglu-review-controls'


def read(path):
    with path.open(encoding='utf-8',newline='') as f:
        return list(csv.DictReader(f))


def write(path, rows):
    if rows:
        with path.open('w',encoding='utf-8',newline='') as f:
            writer = csv.DictWriter(f,fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)


def scores(samples):
    gaps=[float(row['gap_high_ms'] or 'inf') for row in samples]
    completion=[float(row['completion_high_ms'] or 'inf') for row in samples]
    bounded=[x for x in gaps if x!=float('inf')]
    row=dict(offered=len(gaps),bounded=len(bounded),p50_gap_ms=median(bounded) if bounded else '',
             deadline40=sum(t<=40 for t in completion))
    for gap in (1,2,5):
        row[f'gap{gap}']=sum(g<=gap for g in gaps)
        row[f'joint{gap}']=sum(g<=gap and t<=40 for g,t in zip(gaps,completion))
    return row


def score():
    jobs=json.loads((OUTPUT/'jobs.json').read_text())
    controls={k:v for k,v in json.loads((ARCHIVE/'jobs.json').read_text()).items()
              if k in ('jitter-1','jitter-5','loss-1pct','tcp-50','tcp-150','scale-2','gap-20','return-only')}
    trials,pooled,phases=[],[],[]
    for case,job in {**controls,**jobs}.items():
        folder=ROOT/'results'/('live-'+job)
        state=folder/'campaign.json'
        if not state.exists():
            continue
        run=json.loads(state.read_text())
        if run['status']!='complete':
            continue
        if not run['queues_restored'] or len(run['completed'])!=6:
            raise ValueError(f'Incomplete evidence for {case}')
        allrows={}
        phase_rows={}
        plans_by_rep={}
        cfg=REVIEW_CASES[case] if case in REVIEW_CASES else CASES[case]
        for name in run['completed']:
            _,rep,code=name.split('-',2)
            arm=folder/name/'arm'
            meta=json.loads((arm/'run.json').read_text())
            evidence=meta['change_source_ns']
            rows=read(arm/'socket-access.csv')
            manifest=[r for r in read(arm/'manifest.csv') if r['receiver']=='0']
            if len(rows)!=300 or [(r['coflow_id'],r['message_id']) for r in rows]!=[(r['coflow_id'],r['message_id']) for r in manifest]:
                raise ValueError(f'Inconsistent offers in {name}')
            label={'D':'DISCO','D-trace-off':'DISCO trace off','saglu-app-ping':'SAGLU full',
                   'replay-disco':'DISCO replay','replay-etf':'ETF replay'}[code]
            if code=='saglu-app-ping' and meta.get('ping_divisor',1)==2:
                label='SAGLU half'
            achieved=evidence.get('achieved_mbps','')
            if cfg['cross']:
                achieved=json.loads((arm.parent/'tcp.json').read_text())['achieved_mbps']
            if code.startswith('replay-'):
                replay=json.loads((arm/'replay.json').read_text())
                identity=replay['source_manifest_sha256'],replay['plans']
                if plans_by_rep.setdefault(rep,identity)!=identity:
                    raise ValueError('Different input plans in a scheduler pair')
            window=evidence.get('offer_elapsed_seconds')
            trials.append(dict(case=case,method=label,repeat=rep,**scores(rows),achieved_mbps=achieved,
                      process_cpu_pct=100*evidence['offer_process_seconds']/window if window else '',
                      app_thread_cpu_pct=100*evidence['offer_send_thread_seconds']/window if window else ''))
            allrows.setdefault(label,[]).extend(rows)
            if case in ('half-return-only','two-site-emulated'):
                steps=evidence['suite_steps']
                if len(steps)!=len(cfg['phases'])-1:
                    raise ValueError('Missing phase transition')
                for r,m in zip(rows,manifest):
                    t=int(m['created_mono_ns'])
                    phase=sum(s['after_ns']<=t for s in steps)
                    if any(s['before_ns']<=t<s['after_ns'] for s in steps):
                        phase=-1
                    phase_rows.setdefault((label,phase),[]).append(r)
        for label,rows in allrows.items():
            if len(rows)!=900:
                raise ValueError('Incomplete pooled denominator')
            pooled.append(dict(case=case,method=label,**scores(rows)))
        phases.extend(dict(case=case,method=label,phase=phase,**scores(rows))
                      for (label,phase),rows in sorted(phase_rows.items()))
    write(OUTPUT/'review-trials.csv',trials)
    write(OUTPUT/'review-summary.csv',pooled)
    write(OUTPUT/'review-phases.csv',phases)
    return trials,pooled,phases


if __name__=='__main__':
    t,p,h=score()
    print(f'{len(t)} verified run records, including historical controls')
