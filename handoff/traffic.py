"""八路独立客户端持续提交，跨一次正切与一次回切；逐条记录原始往返。"""
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import hclient


class Traffic:
    """每个分片一个独立客户端（独立 HTTPConnection），按固定节拍提交。"""

    def __init__(self, run, lanes, period_ms, shards):
        self.run, self.period, self.shards = run, period_ms / 1000, shards
        self.stop = Event()
        self.pool = ThreadPoolExecutor(max_workers=lanes)
        self.futures = [self.pool.submit(self._writer, shard) for shard in shards]

    def _writer(self, shard):
        revision, sequence, rows = 0, 0, []
        while not self.stop.is_set():
            sequence += 1
            request_id = f'{self.run}-s{shard}:{sequence}'
            body = {'subscription': self.run, 'shard': shard, 'request_id': request_id,
                    'expected_revision': revision, 'offset': sequence * 3}
            result = hclient.call('/span/confirm', body)
            rows.append({'lane': shard, 'sent': body, 'status': result['status'],
                         'received': result['data'], **result['clock']})
            if result['status'] == 200:
                revision = result['data']['receipt']['revision']
            self.stop.wait(self.period)
        return rows

    def finish(self):
        self.stop.set()
        self.pool.shutdown()
        return sorted((row for fut in self.futures for row in fut.result()),
                      key=lambda row: row['start_us'])
