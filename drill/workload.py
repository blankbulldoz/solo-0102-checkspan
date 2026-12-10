from concurrent.futures import ThreadPoolExecutor
from threading import Event, Lock


def intent(subscription, shard, request_id, expected, offset):
    return {'subscription': subscription, 'shard': shard, 'request_id': request_id,
            'expected_revision': expected, 'offset': offset}


def target_intent(subscription, shard, request_id, expected, offset):
    """A call that asks to be judged by its target, not by its stale revision."""
    return {'subscription': subscription, 'shard': shard, 'request_id': request_id,
            'expected_revision': expected, 'offset': offset, 'mode': 'target'}


def push(client, data):
    code, result, clock = client.call('/span/confirm', data)
    return clock | {'sent': data, 'status': code, 'received': result}


def call_target(client, data, attempts):
    """Drive one target call to a terminal result, counting every round trip.

    A target already met is terminal on the first reply.  A target still above the
    position keeps the conditional guard, so if a competing request advanced the
    revision in between, the reply is a revision conflict and the caller re-reads
    the current revision it was handed and tries the same target again.  The
    operation's latency is the sum of all replies it needed.
    """
    total = 0
    sample = None
    while len(attempts) < 8:
        sample = push(client, data)
        total += sample['ms']
        attempts.append(sample)
        if sample['status'] == 200:
            return sample, total
        if sample['status'] == 409 and sample['received']['error'] == 'revision_conflict':
            current = sample['received'].get('current') or {}
            data = data | {'expected_revision': current.get('revision', data['expected_revision'])}
            continue
        break
    return sample, total


class Load:
    def __init__(self, client, name, lanes, period):
        self.make_client, self.name, self.period = client, name, period
        self.stop = Event()
        self.pool = ThreadPoolExecutor(max_workers=lanes)
        self.futures = [self.pool.submit(self.writer, shard) for shard in range(lanes)]

    def writer(self, shard):
        client = self.make_client()
        revision, sequence = 0, 0
        records = []
        try:
            while not self.stop.is_set():
                sequence += 1
                data = intent(self.name, shard, f'{self.name}-{shard}:{sequence}', revision, sequence * 3)
                sample = push(client, data)
                records.append(sample)
                if sample['status'] == 200:
                    revision = sample['received']['receipt']['revision']
                self.stop.wait(self.period)
        finally:
            client.close()
        return records

    def finish(self):
        self.stop.set()
        self.pool.shutdown()
        return sorted((sample for future in self.futures for sample in future.result()),
                      key=lambda sample: sample['start_us'])


class TargetLoad:
    """Contending target-mode writers over a fixed set of partitions.

    Eight independent clients rotate across four partitions; each client alternates
    high targets (ahead of the live position, so the call must still advance under
    the conditional guard) and low targets (already met, so the call must return a
    verifiable satisfied result without writing).
    """

    def __init__(self, make_client, name, clients, shards, rounds, period, high_every=2):
        self.make_client, self.name = make_client, name
        self.clients, self.shards, self.rounds = clients, shards, rounds
        self.period, self.high_every = period, high_every
        self.stop = Event()
        self.counter, self.counter_lock = 0, Lock()
        self.pool = ThreadPoolExecutor(max_workers=clients)
        self.futures = [self.pool.submit(self.writer, worker) for worker in range(clients)]

    def reserve_high(self):
        # Shared and monotone, so a high target is above everything already handed
        # out even when workers drift apart in round number.
        with self.counter_lock:
            self.counter += 1
            return self.counter

    def writer(self, worker):
        client = self.make_client()
        ops = []
        revisions, offsets = {}, {}
        try:
            for round_no in range(1, self.rounds + 1):
                if self.stop.is_set():
                    break
                shard = (worker + round_no) % self.shards
                high = (worker + round_no) % self.high_every == 0
                # A high target is ahead of every target handed out so far, so it
                # still has to advance under the conditional guard (unless a later
                # high lands first, in which case it is legitimately already met).
                # A low target is at or below a position this client has already
                # observed, so another writer must already have met it and the call
                # must come back satisfied without writing.
                offset = self.reserve_high() * 1000_000 + shard if high \
                    else max(1, offsets.get(shard, 1))
                data = target_intent(self.name, shard, f'{self.name}-{worker}:{round_no}',
                                     revisions.get(shard, 0), offset)
                attempts = []
                sample, total = call_target(client, data, attempts)
                if sample['status'] == 200:
                    found = sample['received']['position']
                    revisions[shard] = max(revisions.get(shard, 0), found['revision'])
                    offsets[shard] = max(offsets.get(shard, 0), found['offset_value'])
                ops.append({'worker': worker, 'round': round_no, 'shard': shard, 'high': high,
                            'target': offset, 'status': sample['status'],
                            'satisfied': bool(sample['received'].get('satisfied'))
                            if sample['status'] == 200 else False,
                            'advanced': bool(sample['received'].get('advanced'))
                            if sample['status'] == 200 else False,
                            'duplicate': bool(sample['received'].get('duplicate'))
                            if sample['status'] == 200 else False,
                            'ms': round(total, 3), 'attempts': len(attempts),
                            'received': sample['received'], 'sent': data})
                self.stop.wait(self.period)
        finally:
            client.close()
        return ops

    def finish(self):
        self.stop.set()
        self.pool.shutdown()
        return sorted((op for future in self.futures for op in future.result()),
                      key=lambda op: op['round'] * 1000 + op['worker'])
