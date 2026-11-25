"""Offline measures for the 15/30/50 to 65/30/50 ms three-sink inversion."""

TARGET_HOLDS_MS = {'sink-1': 0, 'sink-2': 35, 'sink-3': 15}
# Zero-based probe offsets within the 25-round target burst.
PHASE_TRIGGER = {'start': 1, 'middle': 9, 'end': 18}


def settled_holds(events, change):
    """First definitely post-step publication in the final sequence of correct vectors."""
    first = None
    count = 0
    for event in reversed(events):
        start = event.get('published_source_ns', event.get('published_start_ns'))
        end = event.get('published_source_ns', event.get('published_end_ns'))
        v = event.get('forecast')
        if (start is None or start < change['after_ns'] or not v or v['reference'] != 'sink-1'
                or end > v['expires_router_ns'] or set(v.get('hold_ns') or {}) != set(TARGET_HOLDS_MS)
                or any(abs(v['hold_ns'][s] / 1e6 - target) > 1 for s, target in TARGET_HOLDS_MS.items())):
            break
        first = (event['burst'] + 1, start, end)
        count += 1
    if first is None:
        return dict(recovered=False, burst=None, latency_ms=None, consecutive_publications=0)
    burst, start, end = first
    return dict(recovered=True, burst=burst, consecutive_publications=count,
                latency_ms=[(start-change['after_ns']) / 1e6, (end-change['before_ns']) / 1e6])


def phase_placement(events, change, target_burst):
    """Require the entire router-step bracket to fit within one measured burst third."""
    rows = sorted((r['seq'], r['tx_router_ns']) for r in events[target_burst-1]['samples']
                  if r['sink'] == 'sink-1')
    first_seq = 25 * (target_burst - 1)
    if [seq for seq, _ in rows] != list(range(first_seq, first_seq + 25)):
        return 'unverified'
    lo, hi = change['before_ns'], change['after_ns']
    for phase, left, right in [('start', 0, 8), ('middle', 8, 17), ('end', 17, 24)]:
        upper = rows[right][1]
        if rows[left][1] <= lo and (hi < upper or (right == 24 and hi == upper)):
            return phase
    return 'outside or crosses boundary'
