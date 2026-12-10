import hashlib
import json
from dataclasses import dataclass

from . import inputs, receipts
from .errors import Rejection

MIN_MEMBERS = 2
MAX_MEMBERS = 8


def _pick(data, *keys):
    for key in keys:
        if key in data:
            return data[key]
    return None


@dataclass(frozen=True)
class MemberIntent:
    shard: int
    expected: int
    offset: int

    @classmethod
    def read(cls, data):
        if not isinstance(data, dict):
            raise Rejection('invalid_group_member', 400)
        shard = inputs.shard_number(_pick(data, 'shard', 'partition'))
        expected = inputs.integer(_pick(data, 'expected_revision', 'expected'), 0, 2**53 - 1) \
            if _pick(data, 'expected_revision', 'expected') is not None else 0
        offset = inputs.integer(_pick(data, 'offset', 'target_offset', 'target'), 1, 2**53 - 1)
        return cls(shard, expected, offset)

    def check(self, current):
        if self.expected != current['revision']:
            raise Rejection('revision_conflict', shard=self.shard, expected=self.expected,
                            current=current)
        if self.offset <= current['offset_value']:
            raise Rejection('offset_not_forward', shard=self.shard, offset=self.offset,
                            current=current)
        return self.expected + 1


@dataclass(frozen=True)
class GroupIntent:
    request_id: str
    subscription: str
    members: tuple

    @classmethod
    def read(cls, data):
        if not isinstance(data, dict):
            raise Rejection('invalid_json', 400)
        request_id = inputs.identity(_pick(data, 'request_id', 'group_request_id'))
        subscription = inputs.name(_pick(data, 'subscription'))
        raw_members = _pick(data, 'members', 'partitions', 'shards', 'groups')
        if not isinstance(raw_members, list) or not MIN_MEMBERS <= len(raw_members) <= MAX_MEMBERS:
            raise Rejection('invalid_group_size', 400, minimum=MIN_MEMBERS, maximum=MAX_MEMBERS)
        members = tuple(MemberIntent.read(item) for item in raw_members)
        shards = [member.shard for member in members]
        if len(set(shards)) != len(shards):
            raise Rejection('duplicate_group_shard', 400)
        return cls(request_id, subscription, tuple(sorted(members, key=lambda m: m.shard)))

    def fingerprint(self):
        canonical = {'request_id': self.request_id, 'subscription': self.subscription,
                     'members': [{'shard': m.shard, 'expected_revision': m.expected,
                                  'offset': m.offset} for m in self.members]}
        return hashlib.sha256(json.dumps(canonical, sort_keys=True, separators=(',', ':')).encode()
                              ).hexdigest()

    def member_request_id(self, ordinal):
        return f'{self.request_id}:g{ordinal}'

    def require_match(self, saved):
        if self.fingerprint() != saved['body_fingerprint'] or self.subscription != saved['subscription']:
            raise Rejection('request_identity_conflict')


GROUP_FIELDS = 'request_id, subscription, body_fingerprint, member_count, epoch, origin'


def get_group(conn, request_id):
    return conn.execute(f'SELECT {GROUP_FIELDS}, mirror_due FROM group_receipts WHERE request_id=%s',
                       (request_id,)).fetchone()


def save_group(conn, row, mirror_due):
    return conn.execute(f'''INSERT INTO group_receipts ({GROUP_FIELDS}, mirror_due)
                           VALUES (%s,%s,%s,%s,%s,%s,%s) RETURNING {GROUP_FIELDS}''',
                        (row['request_id'], row['subscription'], row['body_fingerprint'],
                         row['member_count'], row['epoch'], row['origin'], mirror_due)).fetchone()


def save_members(conn, group_request_id, member_rows):
    for ordinal, row in member_rows:
        conn.execute('''INSERT INTO group_receipt_members
                        (group_request_id, ordinal, request_id, shard, offset_value, revision)
                        VALUES (%s,%s,%s,%s,%s,%s)''',
                     (group_request_id, ordinal, row['request_id'], row['shard'],
                      row['offset_value'], row['revision']))


def member_rows(conn, group_request_id):
    return conn.execute(f'''SELECT c.{receipts.FIELDS.replace(', ', ', c.')}
                            FROM confirmations c
                            JOIN group_receipt_members m ON m.request_id = c.request_id
                            WHERE m.group_request_id=%s ORDER BY m.ordinal''',
                        (group_request_id,)).fetchall()


def view(conn, group):
    members = member_rows(conn, group['request_id'])
    return {'request_id': group['request_id'], 'subscription': group['subscription'],
            'body_fingerprint': group['body_fingerprint'], 'member_count': group['member_count'],
            'epoch': group['epoch'], 'origin': group['origin'],
            'members': [{'request_id': row['request_id'], 'shard': row['shard'],
                         'expected_revision': row['revision'] - 1, 'revision': row['revision'],
                         'offset': row['offset_value']} for row in members]}


def due_envelopes(conn, limit):
    groups = conn.execute(f'''SELECT {GROUP_FIELDS} FROM group_receipts WHERE mirror_due
                              ORDER BY serial_no LIMIT %s''', (limit,)).fetchall()
    envelopes = []
    for group in groups:
        envelopes.append({'group': dict(group), 'members': [dict(row) for row in
                                                             member_rows(conn, group['request_id'])]})
    return envelopes


def pending(conn):
    return conn.execute('SELECT EXISTS (SELECT 1 FROM group_receipts WHERE mirror_due) AS waiting'
                        ).fetchone()['waiting']


def has_backlog(conn, limit):
    return conn.execute('SELECT EXISTS (SELECT 1 FROM group_receipts WHERE mirror_due OFFSET %s) AS behind',
                        (limit,)).fetchone()['behind']


def settle(conn, request_ids):
    conn.execute('UPDATE group_receipts SET mirror_due=false WHERE request_id=ANY(%s) AND mirror_due',
                 (request_ids,))


def all_groups(conn, limit):
    groups = conn.execute(f'SELECT {GROUP_FIELDS} FROM group_receipts ORDER BY request_id LIMIT %s',
                          (limit,)).fetchall()
    return [view(conn, group) for group in groups]


def inventory_groups(conn, limit):
    grows = conn.execute(f'SELECT {GROUP_FIELDS} FROM group_receipts ORDER BY request_id LIMIT %s',
                         (limit,)).fetchall()
    if not grows:
        return []
    ids = [group['request_id'] for group in grows]
    joined = conn.execute(f'''SELECT m.group_request_id AS group_request_id, m.ordinal AS ordinal,
                                     c.{receipts.FIELDS.replace(', ', ', c.')}
                              FROM group_receipt_members m
                              JOIN confirmations c ON c.request_id = m.request_id
                              WHERE m.group_request_id = ANY(%s)
                              ORDER BY m.group_request_id, m.ordinal''', (ids,)).fetchall()
    by_group = {}
    for row in joined:
        by_group.setdefault(row['group_request_id'], []).append(row)
    result = []
    for group in grows:
        members = []
        for row in by_group.get(group['request_id'], []):
            members.append({'request_id': row['request_id'], 'shard': row['shard'],
                            'expected_revision': row['revision'] - 1, 'revision': row['revision'],
                            'offset': row['offset_value']})
        result.append({'request_id': group['request_id'], 'subscription': group['subscription'],
                       'body_fingerprint': group['body_fingerprint'],
                       'member_count': group['member_count'], 'epoch': group['epoch'],
                       'origin': group['origin'], 'members': members})
    return result
