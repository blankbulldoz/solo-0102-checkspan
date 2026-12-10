from concurrent.futures import ThreadPoolExecutor
from threading import Event


def intent(subscription, shard, request_id, expected, offset):
    return {'subscription': subscription, 'shard': shard, 'request_id': request_id,
            'expected_revision': expected, 'offset': offset}


def range_intent(subscription, shard, request_id, expected, range_start, range_end):
    return {'subscription': subscription, 'shard': shard, 'request_id': request_id,
            'expected_revision': expected, 'range_start': range_start, 'range_end': range_end}


def push(client, data):
    code, result, clock = client.call('/span/confirm', data)
    return clock | {'sent': data, 'status': code, 'received': result}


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
