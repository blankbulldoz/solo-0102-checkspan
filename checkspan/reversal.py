from dataclasses import dataclass

from . import inputs
from .errors import Rejection


@dataclass(frozen=True)
class RollbackIntent:
    request_id: str
    subscription: str
    shard: int
    seen_revision: int
    seen_offset: int
    offset: int
    epoch: int

    @classmethod
    def read(cls, data):
        return cls(inputs.identity(data.get('request_id')), inputs.name(data.get('subscription')),
                   inputs.shard_number(data.get('shard')),
                   inputs.integer(data.get('seen_revision'), 0, 2**53 - 1),
                   inputs.integer(data.get('seen_offset'), 0, 2**53 - 1),
                   inputs.integer(data.get('offset'), 0, 2**53 - 1),
                   inputs.integer(data.get('epoch'), 1, 2**31 - 1))

    def require_replay(self, saved):
        if (self.subscription, self.shard, self.seen_revision, self.offset) != (
            saved['subscription'], saved['shard'], saved['from_revision'], saved['to_offset']
        ):
            raise Rejection('rollback_identity_conflict')

    def require_visible(self, current, epoch):
        # The operator submits the revision and offset the desk showed them.  A rollback
        # only applies to exactly that snapshot, so a stale page, a concurrent writer or
        # a second reversal in between all produce position_changed instead of guessing.
        if (self.seen_revision, self.seen_offset) != (current['revision'], current['offset_value']):
            raise Rejection('position_changed', current=current,
                            seen={'revision': self.seen_revision, 'offset_value': self.seen_offset})
        if self.epoch != epoch:
            raise Rejection('stale_epoch', epoch=epoch)
        if self.offset >= current['offset_value']:
            raise Rejection('offset_not_backward', current=current)
