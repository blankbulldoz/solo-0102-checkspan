"""Automatic catch-up pacing for the mirror worker.

The saved quota and gap stay the normal rhythm. While a real backlog exists
and auto-assist is on, the worker borrows a larger batch and removes the
inter-batch gap so the backlog drains quickly. Once the queue is small again
the saved values apply. Hysteresis keeps one-second bursts from flipping the
mode on every arrival. The control desk reads the worker's last reported round
and mode changes so the operator can confirm the return to the normal rhythm.
"""

from time import time_ns

from redis import RedisError

MAX_QUOTA = 128
CATCHUP_GAP_MS = 0
# Entering catch-up for a small backlog would flap on every inbound burst. The
# floor is a few seconds of the usual input at 24 receipts per second.
CATCHUP_ENTER = 64
CATCHUP_EXIT = 8
MODES = ('steady', 'catchup', 'paused')


def plan(state, backlog, previous='steady'):
    """Return the quota, gap and mode for the next mirror round."""
    manual_quota, manual_gap = state['quota'], state['gap_ms']
    if not state['enabled']:
        return {'quota': manual_quota, 'gap_ms': manual_gap, 'mode': 'paused'}
    if not state['assist']:
        return {'quota': manual_quota, 'gap_ms': manual_gap, 'mode': 'steady'}
    if previous == 'catchup':
        if backlog > max(CATCHUP_EXIT, manual_quota):
            return {'quota': min(MAX_QUOTA, max(manual_quota, backlog)),
                    'gap_ms': CATCHUP_GAP_MS, 'mode': 'catchup'}
        return {'quota': manual_quota, 'gap_ms': manual_gap, 'mode': 'steady'}
    if backlog >= max(CATCHUP_ENTER, manual_quota + 1):
        return {'quota': min(MAX_QUOTA, max(manual_quota, backlog)),
                'gap_ms': CATCHUP_GAP_MS, 'mode': 'catchup'}
    return {'quota': manual_quota, 'gap_ms': manual_gap, 'mode': 'steady'}


def observed(state, backlog, directive):
    """Describe the round that just ran, including the operator's saved values."""
    return {'mode': directive['mode'], 'backlog': backlog,
            'effective_quota': directive['quota'], 'effective_gap_ms': directive['gap_ms'],
            'saved_quota': state['quota'], 'saved_gap_ms': state['gap_ms'], 'revision': state['revision'],
            'assist': bool(state['assist']), 'observed_us': time_ns() // 1000}


def remember(exchange, observed, previous):
    """Keep a short, durable trail of mode changes for the desk."""
    if observed['mode'] == previous:
        return False
    entry = {'mode': observed['mode'], 'at_us': observed['observed_us'],
             'backlog': observed['backlog'], 'effective_quota': observed['effective_quota'],
             'effective_gap_ms': observed['effective_gap_ms'], 'from': previous}
    try:
        if previous in MODES:
            entry['from'] = previous
        exchange.transition(entry)
        return True
    except RedisError:
        return False


def view(state, snapshot, exchange):
    """Combine the saved configuration with the worker's last reported round."""
    stores = snapshot.get('stores', {})
    backlog = (stores.get(state['active']) or {}).get('queued')
    if isinstance(backlog, int):
        step = plan(state, backlog)
        derived = {'mode': step['mode'], 'backlog': backlog, 'effective_quota': step['quota'],
                   'effective_gap_ms': step['gap_ms']}
    else:
        derived = None
    try:
        reported = exchange.reported()
        changes = exchange.transitions()
    except (RedisError, ValueError, TypeError):
        reported, changes = None, []
    if not isinstance(reported, dict) or reported.get('mode') not in MODES \
            or reported.get('revision') != state['revision'] \
            or not {'mode', 'backlog', 'effective_quota', 'effective_gap_ms'} <= reported.keys():
        reported = None
    chosen = reported or derived
    if chosen is None:
        chosen = {'mode': 'unknown', 'backlog': backlog, 'effective_quota': state['quota'],
                  'effective_gap_ms': state['gap_ms']}
    # Tolerate a partially written report from a worker restart.
    fields = {key: chosen.get(key) for key in ('mode', 'backlog', 'effective_quota', 'effective_gap_ms')}
    if None in (fields['mode'], fields['effective_quota'], fields['effective_gap_ms']):
        fields = {'mode': 'unknown', 'backlog': backlog, 'effective_quota': state['quota'],
                  'effective_gap_ms': state['gap_ms']}
    return fields | \
           {'saved_quota': state['quota'], 'saved_gap_ms': state['gap_ms'],
            'assist': bool(state['assist']), 'source': 'worker' if reported else 'derived',
            'observed_us': chosen.get('observed_us', time_ns() // 1000), 'changes': changes}
