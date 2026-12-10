import json

from redis import Redis, ResponseError

from .config import BROKER_URL

STREAM = 'checkspan:mirror:v1'
GROUP = 'projector'
MEMBER = 'mirrorworker'


class Exchange:
    def __init__(self):
        self.bus = Redis.from_url(BROKER_URL, decode_responses=True, socket_timeout=1, socket_connect_timeout=1)

    def prepare(self):
        try:
            self.bus.xgroup_create(STREAM, GROUP, id='0', mkstream=True)
        except ResponseError as error:
            if 'BUSYGROUP' not in str(error):
                raise

    def deliver(self, quota):
        for cursor in ('0', '>'):
            replies = self.bus.xreadgroup(GROUP, MEMBER, {STREAM: cursor}, count=quota)
            messages = replies[0][1] if replies else []
            if messages:
                return [(msg_id, json.loads(fields['receipt'])) for msg_id, fields in messages]
        return []

    def publish(self, rows):
        with self.bus.pipeline(transaction=False) as batch:
            for row in rows:
                batch.xadd(STREAM, {'receipt': json.dumps(row, separators=(',', ':'))})
            batch.execute()

    def complete(self, msg_ids):
        with self.bus.pipeline() as batch:
            batch.xack(STREAM, GROUP, *msg_ids)
            batch.xdel(STREAM, *msg_ids)
            batch.execute()

    def state(self):
        groups = self.bus.xinfo_groups(STREAM)
        group = next(g for g in groups if g['name'] == GROUP)
        return {key: group[key] for key in ('pending', 'lag', 'last-delivered-id')}
