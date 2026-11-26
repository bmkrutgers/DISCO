"""Build the five measured figures for the three-path inversion experiment."""
import argparse
import csv
import json
import re
from collections import Counter, defaultdict
from pathlib import Path
from statistics import median

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.backends.backend_pdf import PdfPages

from plot_pico_recovery import receiver_intervals
from run_pico_disco import PICO, ROOT, ROLES

COLORS = {"fq": "#0072B2", "disco": "#008364", "spread": "#98507C"}
LABEL = {"fq": "FQ", "disco": "PICO + DISCO"}
TESTS = {"A": "100 rounds", "B": "25 rounds", "C": "25 rounds + withdrawal",
         "D": "25 rounds + withdrawal, probes continue"}
MS = 1e6


def write(path, rows):
    if rows:
        with path.open("w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)


def records(path):
    with path.open() as f:
        return list(csv.DictReader(f))


def load(folder):
    m = json.loads((folder/"run.json").read_text())
    events = [json.loads(s) for s in (folder/"observations.jsonl").read_text().splitlines()]
    arm, run = m["arm"], folder.parent.name
    test = ("D" if m.get("continuous_change") else "C" if m.get("early_withdrawal") else
            "B" if m.get("rounds", 100) == 25 else "A")
    change = m["change_source_ns"]
    lo, hi = change["before_ns"], change["after_ns"]
    origin = (lo+hi)/2
    pub = next(e["published_source_ns"] for e in events if e.get("forecast") and
               e["forecast"]["reference"] == "sink-1" and e["published_source_ns"] >= lo)
    withdrawal = next((e["withdrawal"]["withdrawn_source_ns"] for e in events
                       if e.get("withdrawal", {}).get("withdrawn_source_ns") is not None), None)
    by_version = {e["forecast"]["version"]: e["forecast"] for e in events if e["forecast"]}
    intervals = dict(receiver_intervals(folder, events))
    feedback = {(int(r["message_id"]),int(r["receiver"])):float(r["feedback_rtt_us"])/1000
                for r in records(folder/"receipts.csv") if r["status"]=="received"}
    trace = {}
    if arm == "disco":
        for line in (folder/"dequeue.log").read_text().splitlines():
            v = {k:int(n) for k,n in re.findall(r"(\w+)=(\d+)",line)}
            if v["index"] == 0:
                trace[v["coflow"],v["message"],v["receiver"]] = v
    rows = []
    for r in records(folder/"manifest.csv"):
        if r["receiver"] != "0":
            continue
        t, msg, ref = int(r["decision_ns"]), int(r["message_id"]), int(r["reference_receiver"])
        bounds = intervals.get(t)
        row = dict(run=run,test=test,arm=arm,message=msg,decision_ns=t,t_ms=(t-origin)/MS,
                   status=r["pico_status"],version=r["pico_version"],after_reference=t>=pub,
                   lower_gap=None,gap=None,last_low=None,last=None,spread=None,
                   decision_to_ready=None,ready_to_ref_dequeue=None,ref_dequeue_to_rx_upper=None,
                   reference_ack_rtt=feedback.get((msg,ref)))
        if bounds:
            row["lower_gap"] = max(0,max(a[0]-b[1] for i,a in enumerate(bounds)
                                         for j,b in enumerate(bounds) if i!=j))/MS
            row["gap"] = max(a[1]-b[0] for i,a in enumerate(bounds)
                             for j,b in enumerate(bounds) if i!=j)/MS
            last = max(b[1] for b in bounds)
            row["last"], row["last_low"] = (last-t)/MS, (max(b[0] for b in bounds)-t)/MS
            if row["status"] == "ready" and (last < lo or t > hi):
                v = by_version[int(r["pico_version"])]
                if v["session"] != r["pico_session"] or not v["decision_router_ns"] <= t <= v["expires_router_ns"]:
                    raise ValueError("Forecast identity or validity mismatch")
                truth = [15 if last < lo else 65,30,50]
                errors = [v["delay_ns"][role]/MS - target for role,target in zip(ROLES,truth)]
                row["spread"] = max(errors)-min(errors)
            if arm == "disco":
                v = trace[int(r["coflow_id"]),msg,ref]
                row.update(decision_to_ready=(v["ready_ns"]-t)/MS,
                           ready_to_ref_dequeue=(v["ref_dequeue_ns"]-v["ready_ns"])/MS,
                           ref_dequeue_to_rx_upper=(bounds[ref][1]-v["ref_dequeue_ns"])/MS)
        rows.append(row)
    # Completion at the last receiver. A missing timestamp or sequence breaks the streak.
    recovery = None
    for i,r in enumerate(rows):
        streak = rows[i:i+11]
        if (r["decision_ns"]>hi and len(streak)==11 and all(
                s["message"]==r["message"]+j and s["gap"] is not None and s["gap"]<=1
                for j,s in enumerate(streak))):
            recovery = ((r["decision_ns"]-hi)/MS+r["last_low"], (r["decision_ns"]-lo)/MS+r["last"])
            break
    def relative(stamp):
        return None if stamp is None else ((stamp-hi)/MS,(stamp-lo)/MS)
    marker = dict(run=run,test=test,arm=arm,change_width=(hi-lo)/MS,withdrawal=relative(withdrawal),
                  publication=relative(pub),recovery=recovery)
    samples = [r for e in events for r in e["samples"]]
    # Count requests per receiver. Calibration issues 16 requests per exchange, even on timeout.
    clocks = [s for e in events for v in e["clock_samples"].values() for side in ("before","after") for s in v[side]]
    start=min(s["t1"] for s in clocks)
    stop=max(s["t4"] for s in clocks)
    secs=(stop-start)/1e9
    counts=Counter(s["sink"] for s in samples)
    if len(counts)!=3 or len(set(counts.values()))!=1:
        raise ValueError("Unequal per-receiver probe counts")
    n=next(iter(counts.values()))
    cal=2*16*len(events)
    load_row=dict(run=run,test=test,arm=arm,seconds=secs,beacons=n,clock_requests=cal,
                  beacon_pps=n/secs,beacon_IP_Bps=56*n/secs,clock_pps=cal/secs,
                  total_request_IP_Bps=56*(n+cal)/secs,
                  percent_of_100Mbps=100*8*56*(n+cal)/secs/1e8)
    return rows,marker,load_row


def cdf(ax, values, color, label):
    xs=sorted(values)
    if not xs:
        return
    ax.step([xs[0]]+xs,[0]+[100*(i+1)/len(xs) for i in range(len(xs))],
            where="post",lw=1.9,color=color,label=label)


def values(rows, key):
    return [r[key] for r in rows if r[key] is not None]


def stats(xs):
    return f"{median(xs):.2f} ms  /  {100*sum(x<=1 for x in xs)/len(xs):.1f}%" if xs else "no scores"


def base(num, title, subtitle):
    fig=plt.figure(figsize=(11,8))
    fig.text(.07,.945,f"Figure {num}   {title}",fontsize=20,weight="bold")
    fig.text(.07,.902,subtitle,fontsize=11)
    return fig


def grid(fig, top=.83, bottom=.20):
    axes=fig.subplots(2,2)
    fig.subplots_adjust(left=.09,right=.97,top=top,bottom=bottom,hspace=.78,wspace=.28)
    return axes.flat


def setup(ax,title,xlabel,log=False):
    ax.set(title=title,xlabel=xlabel,ylabel="Updates at or below (%)",ylim=(-2,103))
    ax.title.set_fontsize(11)
    if log:
        ax.set_xscale("log")
        ax.set_xlim(.07,80)
        ax.set_xticks([.1,1,10,50],["0.1","1","10","50"])
        ax.axvline(1,color="#58636d",ls=":",lw=1)
    ax.grid(alpha=.18)


def note(fig,y,s):
    fig.text(.07,y,s,fontsize=9.5,va="top")


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root",type=Path,default=PICO/"results")
    parser.add_argument("--output",type=Path,default=ROOT/"pico-five-figures")
    parser.add_argument("--publication",action="store_true",help="require three complete paired runs per test")
    args=parser.parse_args()
    rows=[]; markers=[]; loads=[]
    for path in sorted(args.root.rglob("run.json")):
        m=json.loads(path.read_text())
        if (m.get("arm") not in LABEL or not m.get("change_source_ns") or m.get("requested_phase")
                or m.get("status")!="complete" or set(m["topology"]["paths"])!=set(ROLES)):
            continue
        obs,marker,load_row=load(path.parent)
        rows.extend(obs); markers.append(marker); loads.append(load_row)
    group=defaultdict(list)
    for r in rows:
        group[r["test"],r["arm"]].append(r)
    runs={(t,a):{r["run"] for r in group[t,a]} for t in TESTS for a in LABEL}
    if any(not runs[t,"fq"] or runs[t,"fq"]!=runs[t,"disco"] for t in TESTS):
        parser.error("All four tests require matching complete FQ and DISCO runs")
    three=all(len(s)==3 for s in runs.values())
    if args.publication and not three:
        parser.error("Publication figures require three independent run pairs per test")
    out=args.output
    out.mkdir(exist_ok=True,parents=True)
    write(out/"updates.csv",rows); write(out/"changes.csv",markers); write(out/"probe-load.csv",loads)
    status="Three independent runs per curve" if three else "Pilot data   |   "+", ".join(f"{t}: {len(runs[t,'fq'])} pair" for t in TESTS)
    def export(pdf,fig,n):
        fig.savefig(out/f"figure-{n}.png",dpi=145)
        pdf.savefig(fig); plt.close(fig)
    with PdfPages(out/"PICO-DISCO-five-figures.pdf") as pdf:
        fig=base(1,"Do the copies arrive together?",status+"   |   Three receivers, one point per bounded update.")
        for ax,t in zip(grid(fig,bottom=.25),TESTS):
            lines=[]
            for a in LABEL:
                rr=group[t,a]; xs=values(rr,"gap")
                cdf(ax,xs,COLORS[a],LABEL[a])
                lines.append(f"{LABEL[a]}   {stats(xs)}   ({len(xs)}/{len(rr)})")
            setup(ax,f"{t}   {TESTS[t]}","First-to-last gap, upper bound (ms)",True)
            ax.legend(fontsize=8,loc="lower right")
            ax.text(.01,-.38,"\n".join(lines),transform=ax.transAxes,fontsize=8,va="top")
        note(fig,.09,"Read the height at 1 ms. Each caption gives the median, percent within 1 ms, and updates scored / sent.")
        note(fig,.052,"A–C pause probes during the change. D keeps probing. FQ uses the scheduler’s FQ path with compensation disabled.")
        export(pdf,fig,1)
        d=sorted(runs["D","disco"])[0]
        fig=base(2,"What happens when one path slows down?","Test D   |   Sink 1 changes from 15 to 65 ms. Sink 2 stays at 30 ms and sink 3 at 50 ms.")
        axes=fig.subplots(2,1,sharex=True,sharey=True)
        fig.subplots_adjust(left=.1,right=.96,top=.81,bottom=.21,hspace=.35)
        for ax,a in zip(axes,LABEL):
            mark=next(m for m in markers if (m["run"],m["arm"])==(d,a))
            rr=[r for r in group["D",a] if r["run"]==d and -1000<=r["t_ms"]<=2000]
            scored=[r for r in rr if r["gap"] is not None]
            ax.scatter([r["t_ms"] for r in scored],values(scored,"gap"),s=17,color=COLORS[a],zorder=3)
            w=mark["change_width"]/2
            ax.axvspan(-w,w,color="#cdd5dc"); ax.axvline(0,color="#777",lw=.9)
            if a=="disco":
                for key,ls in [("withdrawal",":"),("publication","--")]:
                    val=mark[key]
                    if val: ax.axvline(sum(val)/2,ls=ls,color="#344253",label=f"{key}  {sum(val)/2:.0f} ms")
                ax.legend(fontsize=9,loc="upper right")
            ax.set(ylabel="Gap upper bound (ms)",xlim=(-1000,2000),ylim=(-2,56))
            ax.set_title(f"{LABEL[a]}   ·   {len(scored)}/{len(rr)} scored",loc="left",fontsize=11)
            ax.grid(alpha=.18)
        axes[-1].set_xlabel("Update decision relative to midpoint of router change (ms)")
        note(fig,.12,"Each dot is one update. The shaded band brackets the router change. Each arm uses its own change clock.")
        note(fig,.077,"Old holds can give about 50 ms of spread. Withdrawing them restores the natural 35 ms spread until the new plan arrives.")
        export(pdf,fig,2)
        fig=base(3,"How fast does PICO react?","One observation per path change   |   Horizontal bars include uncertainty in the change time.")
        ax=fig.add_axes([.16,.28,.77,.52])
        for i,t in enumerate(TESTS):
            for m in (m for m in markers if m["arm"]=="disco" and m["test"]==t):
                for k,dy,c in [("withdrawal",.1,"#bf6533"),("recovery",-.1,COLORS["disco"])]:
                    if m[k]:
                        l,h=m[k]; ax.plot([l,h],[3-i+dy]*2,color=c,lw=3)
                        ax.plot((l+h)/2,3-i+dy,"o",color=c,ms=5)
            if t in "AB": ax.text(.99,3-i+.1,"withdrawal disabled",transform=ax.get_yaxis_transform(),ha="right",fontsize=9)
        ax.set(yticks=range(4),yticklabels=list("DCBA"),ylim=(-.45,3.5),xlabel="Milliseconds after the router change")
        ax.grid(axis="x",alpha=.2)
        ax.plot([],[],color="#bf6533",lw=3,label="Withdrawal issued")
        ax.plot([],[],color=COLORS["disco"],lw=3,label="First aligned update delivered")
        ax.legend(loc="upper center",bbox_to_anchor=(.5,-.15),ncol=2,frameon=False)
        note(fig,.13,"Recovery requires an upper gap ≤1 ms for the first update and the next 10 consecutive updates. Missing scores break the streak.")
        note(fig,.085,"Recovery ends at the first update’s last receipt. The next 10 confirm it. A repeated-change distribution awaits additional runs.")
        export(pdf,fig,3)
        fig=base(4,"How accurate is the plan each update used?",status+"   |   PICO + DISCO, fresh plans and unambiguous delay settings only.")
        for ax,t in zip(grid(fig,bottom=.25),TESTS):
            rr=[r for r in group[t,"disco"] if r["spread"] is not None]
            for k,c,title in [("spread",COLORS["spread"],"Estimate spread"),("gap",COLORS["disco"],"Arrival gap")]:
                xs=values(rr,k); cdf(ax,xs,c,title)
            setup(ax,f"{t}   {TESTS[t]}","Milliseconds",False)
            ax.set_xscale("symlog",linthresh=.1)
            ax.set_xlim(0,80); ax.set_xticks([0,.1,1,10,50],["0","0.1","1","10","50"])
            ax.axvline(1,color="#58636d",ls=":",lw=1); ax.legend(fontsize=8,loc="lower right")
            ax.text(0,-.38,f"Spread  {stats(values(rr,'spread'))}     Gap  {stats(values(rr,'gap'))}\n"
                    f"Matched / sent   {len(rr)}/{len(group[t,'disco'])}",transform=ax.transAxes,fontsize=8,va="top")
        note(fig,.092,"Spread = largest minus smallest forecast error against the programmed one-way delays. Actual packet delays can vary.")
        note(fig,.055,"Both curves use the same updates. Their separation can include hold rounding, send timing, path jitter and clock uncertainty.")
        export(pdf,fig,4)
        fig=base(5,"What does tighter alignment cost?",status+"   |   Decision to last receipt, including warmup and the change.")        last_times=values(rows,"last")
        for i,t in enumerate(TESTS):
            ax=fig.add_axes([.08+.23*i,.66,.19,.155])
            for a in LABEL:
                rr=group[t,a]; xs=values(rr,"last")
                cdf(ax,xs,COLORS[a],LABEL[a])
                ax.text(0,-.44-(.15 if a=="disco" else 0),
                        f"{LABEL[a]}  {median(xs):.1f} ms  ({len(xs)}/{len(rr)})",
                        transform=ax.transAxes,fontsize=7.4,color=COLORS[a])
            ax.set_title(f"{t}   Whole run",fontsize=10)
            ax.set(xlim=(min(40,min(last_times)),max(115,max(last_times)+1)),ylim=(-3,104),                   xticks=[50,75,100],xlabel="Last receipt (ms)")
            if i==0: ax.set_ylabel("Updates (%)")
            ax.grid(alpha=.18)
        rr=[r for r in group["D","disco"] if r["after_reference"] and r["gap"] is not None]
        fig.text(.08,.514,"Test D after the new reference",weight="bold",fontsize=11)
        acks=[]
        for i,a in enumerate(LABEL):
            ar=[r for r in group["D",a] if r["after_reference"]]; xs=values(ar,"last")
            fig.text(.08,.479-.028*i,f"{LABEL[a]}   {median(xs):.2f} ms median   ({len(xs)}/{len(ar)} scored)",fontsize=9.5)
            ack=values([r for r in ar if r["gap"] is not None],"reference_ack_rtt")
            acks.append(f"{LABEL[a]} {median(ack):.2f} ms" if ack else f"{LABEL[a]} unavailable")
        fig.text(.08,.420,"Source-only ACK check: "+", ".join(acks),fontsize=8.4)
        fig.text(.53,.514,"Inside the DISCO reference copy’s trip",weight="bold",fontsize=11)
        for y,k,label in [(.479,"decision_to_ready","Decision to group ready"),(.451,"ready_to_ref_dequeue","Group ready to reference dequeue"),
                          (.423,"ref_dequeue_to_rx_upper","Reference dequeue to its receipt")]:
            fig.text(.53,y,f"{label}   {median(values(rr,k)):.2f} ms",fontsize=9.5)
        bx=fig.add_axes([.08,.175,.84,.16]); bx.axis("off")
        data=[]
        for t in TESTS:
            ls=[x for x in loads if x["test"]==t and x["arm"]=="disco"]
            sec=sum(x["seconds"] for x in ls)
            n=sum(x["beacons"] for x in ls); cal=sum(x["clock_requests"] for x in ls)
            rate=56*(n+cal)/sec
            data.append([t,f"{n/len(ls):.0f} / {cal/len(ls):.0f}",f"{n/sec:.1f}",f"{cal/sec:.1f}",
                         f"{56*n/sec:,.0f}",f"{rate:,.0f}",f"{rate*8/1e6:.3f}%"])
        table=bx.table(cellText=data,colLabels=["Test","Beacons / clock req.\nper run","Beacon/s","Clock req./s",
                                                "Beacon B/s","Total B/s","% of 100 Mb/s"],loc="center",cellLoc="center")
        table.auto_set_font_size(False); table.set_fontsize(9); table.scale(1,1.55)
        note(fig,.375,"Request traffic per receiver, measured over the full probe session (DISCO runs)")
        note(fig,.115,"Bytes include IPv4 + UDP + payload. The table counts outgoing requests. Replies and link-layer framing are additional.")
        note(fig,.078,"Link share uses a 100 Mb/s reference. A and B send equal beacon counts. B opens four times as many calibration exchanges.")
        note(fig,.041,"All last-copy curves have 0% within 1 ms. Captions give median and scored / sent. Physical transmit time was unrecorded.")
        export(pdf,fig,5)
    print(out)


if __name__=="__main__":
    main()
