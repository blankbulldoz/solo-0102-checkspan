from dataclasses import dataclass

from . import inputs
from .errors import Rejection


@dataclass(frozen=True)
class Intent:
    request_id: str
    subscription: str
    shard: int
    expected: int
    offset: int

    @classmethod
    def read(cls, data):
        return cls(inputs.identity(data.get('request_id')), inputs.name(data.get('subscription')),
                   inputs.shard_number(data.get('shard')),
                   inputs.integer(data.get('expected_revision'), 0, 2**53 - 1),
                   inputs.integer(data.get('offset'), 1, 2**53 - 1))

    def require_match(self, saved):
        if (self.subscription, self.shard, self.offset, self.expected + 1) != (
            saved['subscription'], saved['shard'], saved['offset_value'], saved['revision']
        ):
            raise Rejection('request_identity_conflict')

    def advance(self, current):
        if self.expected != current['revision']:
            raise Rejection('revision_conflict', current=current)
        if self.offset <= current['offset_value']:
            raise Rejection('offset_not_forward', current=current)
        return self.expected + 1
