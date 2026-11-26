"""Matched DISCO and application-ping SAGLU experiment conditions (milliseconds)."""
from math import cos, pi


def case(forward, reverse, *, changes=(), interval=3, jitter=0, loss=0, cross=0):
    return dict(phases=[(forward,reverse),*changes],interval=interval,jitter=jitter,loss=loss,cross=cross)


CASES = {
    'forward-inversion': case([10,30],[30,10],changes=[([30,10],[10,30]),([10,30],[30,10])]),
    'return-only': case([10,30],[10,30],changes=[([10,30],[30,10]),([10,30],[10,30])]),
    'equal': case([10,10],[10,10]),
    **{f'gap-{g}':case([5,5+g],[5,5+g]) for g in (10,20,30,40)},
    'equal-rtt':case([10,30],[30,10]),
}
for name, values in [('sawtooth',[5,12,19,26,33,5,12,19,26,33]),
                     ('cosine',[round(18-13*cos(2*pi*i/5)) for i in range(10)])]:
    phases = [([v,20],[40-v,20]) for v in values]
    CASES[name] = case(*phases[0],changes=phases[1:],interval=1)
for jitter in (1,5):
    CASES[f'jitter-{jitter}'] = case([10,30],[30,10],jitter=jitter)
CASES['loss-1pct'] = case([10,30],[30,10],loss=1)
for rate in (50,150):
    CASES[f'tcp-{rate}'] = case([10,30],[30,10],cross=rate)
for n in (2,4,8,16):
    CASES[f'scale-{n}'] = case([round(10+20*i/(n-1)) for i in range(n)],[10]*n)

# Keep the published 19-case archive and its plot ordering stable.
REVIEW_CASES = {
    # Near and remote site pairs share a delay change, with a 2 ms local tail difference.
    # Each receiver retains its own branch queue. This emulates site delay, not a shared WAN link.
    'two-site-emulated': case([4,6,22,24],[6,4,12,10],interval=2,
        changes=[([4,6,30,32],[6,4,12,10]),([4,6,30,32],[6,4,24,22]),
                 ([4,6,47,49],[6,4,24,22]),([4,6,22,24],[6,4,12,10])]),
    **{f'm1-{rate}':dict(CASES['scale-2'],sender_load_mbps=rate) for rate in (0,30,60,90)},
    'cpu-16': dict(CASES['scale-16'],cpu_pair=True),
    **{f'half-{name}': dict(CASES[name], ping_divisor=2)
       for name in ('equal','gap-10','gap-20','gap-30','gap-40','return-only')},
    **{f'common-{name}': dict(CASES[name], phases=[([10,30],[10,10])])
       for name in ('jitter-1','jitter-5','loss-1pct','tcp-50','tcp-150')},
}
