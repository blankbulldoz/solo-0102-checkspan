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
                parsed = []
                for msg_id, fields in messages:
                    if 'group' in fields:
                        parsed.append((msg_id, 'group', json.loads(fields['group'])))
                    else:
                        parsed.append((msg_id, 'receipt', json.loads(fields['receipt'])))
                return parsed
        return []

    def publish(self, rows=(), group_envelopes=()):
        with self.bus.pipeline(transaction=False) as batch:
            for row in rows:
                batch.xadd(STREAM, {'receipt': json.dumps(row, separators=(',', ':'))})
            for envelope in group_envelopes:
                batch.xadd(STREAM, {'group': json.dumps(envelope, separators=(',', ':'))})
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
