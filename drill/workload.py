from concurrent.futures import ThreadPoolExecutor
from threading import Event


def intent(subscription, shard, request_id, expected, offset):
    return {'subscription': subscription, 'shard': shard, 'request_id': request_id,
            'expected_revision': expected, 'offset': offset}


def push(client, data):
    code, result, clock = client.call('/span/confirm', data)
    return clock | {'sent': data, 'status': code, 'received': result}


class Lane:
    """Sustained confirmations for one partition; can be halted and reseeded at a target."""

    def __init__(self, client, name, shard, period, revision=0, offset=0, sequence=0, tag=''):
        self.make_client, self.name, self.shard, self.period = client, name, shard, period
        self.revision, self.offset, self.sequence, self.tag = revision, offset, sequence, tag
        self.stop = Event()
        self.done = None
        self.records = []


class Load:
    """Eight sustained lanes; a lane can stop at a known revision and restart from a new one."""

    def __init__(self, client, name, lanes, period):
        self.make_client, self.name, self.period = client, name, period
        self.pool = ThreadPoolExecutor(max_workers=lanes * 2 + 2)
        self.lanes = [Lane(client, name, shard, period, sequence=1) for shard in range(lanes)]
        for lane in self.lanes:
            lane.done = self.pool.submit(self.run_lane, lane)

    def run_lane(self, lane):
        stop = lane.stop
        client = self.make_client()
        try:
            while not stop.is_set():
                lane.sequence += 1
                data = intent(self.name, lane.shard, f'{self.name}-{lane.tag}{lane.shard}:{lane.sequence}',
                              lane.revision, lane.offset + 3)
                sample = push(client, data)
                lane.records.append(sample)
                if sample['status'] == 200:
                    lane.revision = sample['received']['receipt']['revision']
                    lane.offset = sample['received']['receipt']['offset_value']
                stop.wait(self.period)
        finally:
            client.close()

    def stop_lane(self, shard):
        """Stop exactly this lane and wait for its in-flight request to leave the wire."""
        lane = self.lanes[shard]
        lane.stop.set()
        lane.done.result()
        return {'shard': shard, 'revision': lane.revision, 'offset': lane.offset, 'issued': lane.sequence}

    def restart_lane(self, shard, revision, offset, tag='r'):
        """This round's new consumer: fresh request identities starting at the rewound position."""
        lane = self.lanes[shard]
        lane.revision, lane.offset, lane.sequence, lane.tag = revision, offset, 0, tag
        lane.stop = Event()
        lane.done = self.pool.submit(self.run_lane, lane)

    def hold(self, shards):
        return [self.stop_lane(shard) for shard in shards]

    def held_intent(self, shard, ahead):
        """A confirmation body fixed before the rollback that this drill keeps for late delivery."""
        lane = self.lanes[shard]
        return intent(self.name, shard, f'{self.name}-late-{shard}:1', lane.revision, lane.offset + ahead)

    def finish(self):
        for lane in self.lanes:
            lane.stop.set()
        self.pool.shutdown()
        return sorted((sample for lane in self.lanes for sample in lane.records),
                      key=lambda sample: sample['start_us'])
