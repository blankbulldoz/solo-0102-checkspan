"""Grouped checkpoint drill: 2..8 shards submitted under one request identity.

The orchestration is driven from drill.rehearsal around the eight-lane write
load and the forward/return cutovers. Every group is recorded with its exact
request body, HTTP clock and receipt so ``drill.run --evidence`` carries the
full group evidence.
"""
from concurrent.futures import ThreadPoolExecutor
from math import ceil
from threading import Event

from .client import Client
from .observations import require

GROUP_PATH = '/span/group/confirm'
RECEIPT_PATH = '/span/group-receipt/'
POSITION_SNAPSHOT = '/span/group-position/'


def group_body(subscription, request_id, members):
    return {'request_id': request_id, 'subscription': subscription,
            'members': [{'shard': shard, 'expected_revision': expected, 'offset': offset}
                        for shard, expected, offset in members]}


def submit_group(client, body, path=GROUP_PATH):
    code, result, clock = client.call(path, body)
    return clock | {'sent': body, 'status': code, 'received': result}


def p95(values):
    if not values:
        return 0
    ordered = sorted(values)
    return ordered[ceil(len(ordered) * .95) - 1]


class GroupDrill:
    def __init__(self, client, run):
        self.client = client
        self.run = run
        self.subscription = run + '-grp'
        self.records = []
        self.confirmed_views = []
        self.waves = []
        self.cursor = 0
        self.pair_count = 0
        self.eight_count = 0
        self.competition = None
        self.atom_check = None
        self.visibility = None
        self.replays = []
        self.dual = None

    def _next_shards(self, count):
        shards = list(range(self.cursor, self.cursor + count))
        self.cursor += count
        return shards

    def wave(self, phase, pairs, eights):
        wave = {'phase': phase, 'pair_groups': pairs, 'eight_groups': eights, 'records': []}
        for index in range(pairs):
            shards = self._next_shards(2)
            request_id = f'{self.run}-pair-{phase}-{index}'
            body = group_body(self.subscription, request_id,
                              [(shard, 0, 1000 + shard * 7 + index) for shard in shards])
            sample = submit_group(self.client, body)
            group = self._check_success(sample, 'pair')
            self.confirmed_views.append(group)
            wave['records'].append(sample)
            self.records.append(sample)
            self.pair_count += 1
        for index in range(eights):
            shards = self._next_shards(8)
            request_id = f'{self.run}-eight-{phase}-{index}'
            body = group_body(self.subscription, request_id,
                              [(shard, 0, 2000 + shard * 13 + index) for shard in shards])
            sample = submit_group(self.client, body)
            group = self._check_success(sample, 'eight')
            self.confirmed_views.append(group)
            wave['records'].append(sample)
            self.records.append(sample)
            self.eight_count += 1
        self.waves.append(wave)
        return wave

    @staticmethod
    def _check_success(sample, kind):
        require(sample['status'] == 200,
                f'{kind} group failed: {sample["status"]} {sample["received"]}')
        received = sample['received']
        group = received.get('group') or {}
        expected_size = 2 if kind == 'pair' else 8
        require(received.get('duplicate') is False, f'{kind} group marked duplicate on first submit')
        require(group.get('member_count') == expected_size and len(group.get('members', [])) == expected_size,
                f'{kind} group receipt has wrong members')
        require(all(m['revision'] == 1 and m['expected_revision'] == 0 for m in group['members']),
                f'{kind} group did not advance every fresh shard to revision 1')
        return group

    def receipt(self, request_id):
        return self.client.ok(RECEIPT_PATH + request_id)

    def replay(self, sample, when):
        body = sample['sent']
        original = sample['received']['group']
        replay = submit_group(self.client, body)
        require(replay['status'] == 200, f'cross-cut replay failed: {replay["status"]} {replay["received"]}')
        require(replay['received'].get('duplicate') is True, 'replayed group was not marked duplicate')
        require(replay['received']['group'] == original,
                'cross-cut replay did not return the same group receipt')
        lookup = self.receipt(body['request_id'])
        require(lookup == original, 'group receipt lookup diverged from submitted receipt')
        evidence = {'when': when, 'request_id': body['request_id'],
                    'served_by': replay['received'].get('served_by'),
                    'served_epoch': replay['received'].get('served_epoch'),
                    'original_origin': original['origin'], 'original_epoch': original['epoch'],
                    'status': replay['status'], 'ms': replay['ms']}
        self.replays.append(evidence)
        return evidence

    def visibility_probe(self):
        """Concurrent snapshot reads of an 8-shard group while it commits.

        Every snapshot of the group's shards must be uniformly before or
        uniformly after the group; a mixed revision vector is impossible under
        the single batch transaction.
        """
        sub = self.run + '-vis'
        shards = list(range(0, 8))
        base_id = f'{self.run}-vis-base'
        base = group_body(sub, base_id, [(s, 0, 3000 + s) for s in shards])
        base_sample = submit_group(self.client, base)
        require(base_sample['status'] == 200, 'visibility base group failed')
        self.confirmed_views.append(base_sample['received']['group'])
        race_id = f'{self.run}-vis-commit'
        race = group_body(sub, race_id, [(s, 1, 4000 + s) for s in shards])
        stop = Event()
        vectors = []

        def reader():
            client = Client()
            try:
                query = ','.join(str(s) for s in shards)
                while not stop.is_set():
                    code, data, clock = client.call(f'{POSITION_SNAPSHOT}{sub}?shards={query}')
                    if code == 200:
                        vectors.append(tuple((row['revision'], row['offset_value'])
                                             for row in data['positions']))
            finally:
                client.close()

        pool = ThreadPoolExecutor(max_workers=1)
        future = pool.submit(reader)
        try:
            stop.wait(0.15)
            commit = submit_group(self.client, race)
            require(commit['status'] == 200, f'visibility commit group failed: {commit["received"]}')
            self.confirmed_views.append(commit['received']['group'])
            stop.wait(0.35)
        finally:
            stop.set()
            pool.shutdown()
            future.result()

        before = tuple((0, 0) for _ in shards)
        base_state = tuple((1, 3000 + s) for s in shards)
        after = tuple((2, 4000 + s) for s in shards)
        mixed = [v for v in vectors if v not in (before, base_state, after)]
        saw_before = base_state in vectors or before in vectors
        saw_after = after in vectors
        require(not mixed, f'recovery snapshot observed a half-committed group: {mixed[:3]}')
        require(saw_before and saw_after,
                f'visibility probe missed a phase (before={saw_before}, after={saw_after}, samples={len(vectors)})')
        self.visibility = {'subscription': sub, 'samples': len(vectors),
                            'uniform_before': vectors.count(base_state) + vectors.count(before),
                            'uniform_after': vectors.count(after), 'mixed': len(mixed),
                            'commit_ms': commit['ms']}
        self.records.append(commit)
        self.eight_count += 1
        return self.visibility

    def run_competition(self):
        """One intra-group race: two groups on the same two old-revision shards
        are fired concurrently. Exactly one wins atomically; the other gets a
        revision conflict and leaves no group receipt or member progress."""
        sub = self.run + '-race'
        shards = [0, 1]
        win_body = group_body(sub, f'{self.run}-race-win',
                              [(s, 0, 5000 + s) for s in shards])
        lose_body = group_body(sub, f'{self.run}-race-lose',
                               [(s, 0, 6000 + s) for s in shards])
        outcomes = []

        def fire(body):
            client = Client()
            try:
                return submit_group(client, body)
            finally:
                client.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(fire, win_body), pool.submit(fire, lose_body)]
            outcomes = [future.result() for future in futures]
        outcomes.sort(key=lambda sample: sample['sent']['request_id'])
        winners = [o for o in outcomes if o['status'] == 200]
        losers = [o for o in outcomes if o['status'] == 409]
        require(len(winners) == 1 and len(losers) == 1,
                f'competition must have exactly one winner/one conflict, got {outcomes}')
        loser = losers[0]
        require(loser['received']['error'] == 'revision_conflict',
                f'racing group rejected with {loser["received"]}')
        winner = winners[0]
        winner_id = winner['sent']['request_id']
        loser_id = loser['sent']['request_id']
        winner_view = winner['received']['group']
        self.confirmed_views.append(winner_view)
        require(winner_view['members'][0]['revision'] == 1 and
                winner_view['members'][1]['revision'] == 1, 'race winner did not advance both shards')

        # The loser identity must not be queryable as a group receipt.
        code, detail, _ = self.client.call(RECEIPT_PATH + loser_id)
        require(code == 404 and detail['error'] == 'unknown_group_receipt',
                f'failed race left a group receipt: {code} {detail}')
        # Both shards must equal the actual winner's targets; the losing group's
        # offsets (whichever identity lost the race) must never appear.
        snapshot = self.client.ok(f'{POSITION_SNAPSHOT}{sub}?shards=0,1')
        got = {row['shard']: (row['revision'], row['offset_value'])
               for row in snapshot['positions']}
        expected_pos = {member['shard']: (member['revision'], member['offset'])
                        for member in winner_view['members']}
        require(got == expected_pos, f'race left mixed positions: got {got}, expected {expected_pos}')
        loser_offsets = {member['offset'] for member in loser['sent']['members']}
        require(not any(value[1] in loser_offsets for value in got.values()),
                'losing race group offsets were applied')

        self.competition = {'subscription': sub, 'winner': winner_id, 'loser': loser_id,
                            'loser_error': loser['received']['error'],
                            'winner_ms': winner['ms'], 'loser_ms': loser['ms'],
                            'winner_group': winner_view}
        self.records.extend(outcomes)

        # Explicit stale-member rejection: one member carries an old revision
        # after an external single confirm advanced that shard; the sibling
        # shard must stay at its virtual position and no group receipt may exist.
        atom_sub = self.run + '-atom'
        competitor = {
            'request_id': f'{self.run}-atom-single', 'subscription': atom_sub, 'shard': 0,
            'expected_revision': 0, 'offset': 9000}
        comp_sample = self._push_single(competitor)
        require(comp_sample['status'] == 200, 'atom competitor single failed')
        bad_body = group_body(atom_sub, f'{self.run}-atom-bad',
                              [(0, 0, 9001), (1, 0, 9100)])
        bad = submit_group(self.client, bad_body)
        require(bad['status'] == 409 and bad['received']['error'] == 'revision_conflict',
                f'stale-member group was not rejected: {bad["status"]} {bad["received"]}')
        require(bad['received'].get('shard') == 0, 'conflict did not name the stale member shard')
        code, detail, _ = self.client.call(RECEIPT_PATH + bad_body['request_id'])
        require(code == 404 and detail['error'] == 'unknown_group_receipt',
                'failed atomic group left a group receipt')
        snap = self.client.ok(f'{POSITION_SNAPSHOT}{atom_sub}?shards=0,1')
        got = {row['shard']: (row['revision'], row['offset_value']) for row in snap['positions']}
        require(got == {0: (1, 9000), 1: (0, 0)},
                f'sibling shard advanced despite failed group: {got}')
        self.atom_check = {'subscription': atom_sub, 'failed_group': bad_body['request_id'],
                           'competitor_request_id': competitor['request_id'],
                           'error': bad['received']['error'], 'failed_shard': 0,
                           'positions_after': got}
        self.records.append(bad)
        return self.competition

    def _push_single(self, body):
        code, result, clock = self.client.call('/span/confirm', body)
        return clock | {'sent': body, 'status': code, 'received': result}

    def wave_sample(self, phase, index=0, kind='pair'):
        wave = next(w for w in self.waves if w['phase'] == phase)
        return wave['records'][index]

    def verify_dual_sides(self, stores):
        """After catch-up, prove every group receipt is identical on both
        databases and every member confirmation is effective exactly once."""
        east, west = stores
        require(east['complete'] and west['complete'], 'inventory truncated during group verification')
        require(east['group_fingerprint'] == west['group_fingerprint'], 'group fingerprints differ')
        expected = {view['request_id']: view for view in self.confirmed_views}
        require(len(expected) == len(self.confirmed_views), 'duplicate confirmed group identity')
        for side_name, store in (('east', east), ('west', west)):
            groups_by_id = {group['request_id']: group for group in store['groups']}
            receipts_by_id = {row['request_id']: row for row in store['receipts']}
            positions = {(row['subscription'], row['shard']): row for row in store['positions']}
            for request_id, view in expected.items():
                actual = groups_by_id.get(request_id)
                require(actual == view, f'{side_name} group receipt {request_id} differs or missing')
                for member in view['members']:
                    member_id = member['request_id']
                    row = receipts_by_id.get(member_id)
                    require(row is not None, f'{side_name} missing member confirmation {member_id}')
                    require(row['subscription'] == view['subscription'] and
                            row['shard'] == member['shard'] and
                            row['offset_value'] == member['offset'] and
                            row['revision'] == member['revision'] and
                            row['epoch'] == view['epoch'] and row['origin'] == view['origin'],
                            f'{side_name} member {member_id} receipt changed')
                    pos = positions.get((view['subscription'], member['shard']))
                    require(pos is not None,
                            f'{side_name} position row missing for member {member_id}')
                    # The member receipt is immutable and checked exactly above.
                    # Its position may have been advanced further by a later group
                    # on the same shard (the visibility base->commit pair); then
                    # only the monotone lineage must hold. When this member is the
                    # latest revision, the stored position must equal its target.
                    require(pos['revision'] >= member['revision'] and
                            pos['offset_value'] >= member['offset'],
                            f'{side_name} position regressed past member {member_id}')
                    if pos['revision'] == member['revision']:
                        require(pos['offset_value'] == member['offset'],
                                f'{side_name} latest position for member {member_id} != group target')
            # The external single that competed with the stale atom group must
            # also be present exactly once on each side at its own target.
            atom_id = self.atom_check['competitor_request_id']
            atom_row = receipts_by_id.get(atom_id)
            require(atom_row is not None and atom_row['offset_value'] == 9000 and
                    atom_row['revision'] == 1, f'{side_name} atom competitor receipt missing')
            atom_pos = positions.get((self.atom_check['subscription'], 0))
            require(atom_pos is not None and atom_pos['revision'] == 1 and
                    atom_pos['offset_value'] == 9000, f'{side_name} atom competitor position wrong')
            # The failed competition/atom identities must have no group ledger row.
            for failed_id in (self.competition['loser'], self.atom_check['failed_group']):
                require(failed_id not in groups_by_id, f'{side_name} kept failed group {failed_id}')
                require(not any(rid.startswith(failed_id + ':g') for rid in receipts_by_id),
                        f'{side_name} kept members of failed group {failed_id}')
        self.dual = {'groups_verified': len(expected),
                     'members_per_group_total': sum(len(v['members']) for v in expected.values()),
                     'group_fingerprint': east['group_fingerprint'],
                     'east_groups': east['summary']['groups'], 'west_groups': west['summary']['groups']}
        return self.dual

    def report(self):
        latencies = [r['ms'] for r in self.records if r['status'] == 200]
        return {'subscription': self.subscription,
                'pair_groups': self.pair_count, 'eight_groups': self.eight_count,
                'group_requests': len(self.records), 'group_p95_ms': p95(latencies),
                'waves': [{'phase': w['phase'], 'pair_groups': w['pair_groups'],
                           'eight_groups': w['eight_groups']} for w in self.waves],
                'competition': self.competition, 'atomic_stale_member': self.atom_check,
                'visibility': self.visibility, 'replays': self.replays, 'dual': self.dual}

    def evidence(self):
        return {'report': self.report(), 'records': self.records}
