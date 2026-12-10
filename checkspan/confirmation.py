from dataclasses import dataclass

from . import inputs
from .errors import Rejection

# A request may ask to be judged by its target instead of by the exact revision it
# last saw.  "conditional" keeps the original contract: the expected revision must
# equal the current revision and the target must move the position forward.
# "target" answers one question: is the position already at least this target?
# When it is, the call returns a verifiable satisfied result without writing.  When
# it is not, the call keeps the conditional guard for the write it still has to do.
MODE_ALIASES = {
    'conditional': 'conditional', 'exact': 'conditional', 'revision': 'conditional',
    'target': 'target', 'at_least': 'target', 'at-least': 'target', 'target_or_greater': 'target',
}
MODE_FLAGS = ('target_mode', 'at_least', 'judge_by_target', 'require_target')


def _flag(data, field):
    if field not in data or data[field] is None:
        return None
    value = data[field]
    if type(value) is not bool:
        raise Rejection('invalid_mode', 400)
    return 'target' if value else 'conditional'


def read_mode(data):
    found = []
    if 'mode' in data and data['mode'] is not None:
        raw = data['mode']
        if not isinstance(raw, str) or raw not in MODE_ALIASES:
            raise Rejection('invalid_mode', 400)
        found.append(MODE_ALIASES[raw])
    found.extend(mode for mode in (_flag(data, field) for field in MODE_FLAGS) if mode)
    if found and any(mode != found[0] for mode in found):
        raise Rejection('invalid_mode', 400)
    return found[0] if found else 'conditional'


@dataclass(frozen=True)
class Intent:
    request_id: str
    subscription: str
    shard: int
    expected: int
    offset: int
    mode: str = 'conditional'

    @classmethod
    def read(cls, data):
        mode = read_mode(data)
        raw_offset = data.get('offset')
        if raw_offset is None and 'target' in data:
            # `target` is accepted as an explicit alias for the target position.
            raw_offset = data['target']
        elif raw_offset is not None and 'target' in data and data['target'] != raw_offset:
            raise Rejection('invalid_target', 400)
        return cls(inputs.identity(data.get('request_id')), inputs.name(data.get('subscription')),
                   inputs.shard_number(data.get('shard')),
                   inputs.integer(data.get('expected_revision'), 0, 2**53 - 1),
                   inputs.integer(raw_offset, 1, 2**53 - 1), mode)

    def require_match(self, saved):
        if self.mode != 'conditional' or saved.get('target_mode', False):
            raise Rejection('request_identity_conflict')
        if (self.subscription, self.shard, self.offset, self.expected + 1) != (
            saved['subscription'], saved['shard'], saved['offset_value'], saved['revision']
        ):
            raise Rejection('request_identity_conflict')

    def require_target_match(self, saved):
        # Target-mode identities are keyed by subscription, shard and target.  The
        # expected revision is deliberately not part of the identity: the whole
        # point of target mode is that another request may have moved the revision
        # on while the target was still not reached.
        if (self.mode != 'target' or not saved.get('target_mode', False)
                or saved.get('target_mark', False)):
            raise Rejection('request_identity_conflict')
        if (self.subscription, self.shard, self.offset) != (
            saved['subscription'], saved['shard'], saved['offset_value']
        ):
            raise Rejection('request_identity_conflict')

    def require_mark_match(self, saved):
        if (self.mode != 'target' or not saved.get('target_mode', False)
                or not saved.get('target_mark', False)):
            raise Rejection('request_identity_conflict')
        if (self.subscription, self.shard, self.offset) != (
            saved['subscription'], saved['shard'], saved['target_value']
        ):
            raise Rejection('request_identity_conflict')

    def advance(self, current):
        if self.expected != current['revision']:
            raise Rejection('revision_conflict', current=current)
        if self.offset <= current['offset_value']:
            raise Rejection('offset_not_forward', current=current)
        return self.expected + 1

    def judge_target(self, current):
        """Return ``'satisfied'`` or fall back to the conditional guard.

        Already-satisfied targets never write.  A target still above the position
        keeps the full conditional protection: the caller must present the current
        revision and may only move the position forward to its target, so a stale
        caller can neither claim a revision the store has not reached nor overwrite
        a later position.
        """
        if current['offset_value'] >= self.offset:
            return 'satisfied'
        return self.advance(current)
