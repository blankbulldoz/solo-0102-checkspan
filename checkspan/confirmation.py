from dataclasses import dataclass

from . import inputs
from .errors import Rejection

LIMIT = 2**53 - 1


@dataclass(frozen=True)
class Intent:
    """Legacy single-target confirmation: the consumer claims one offset."""

    request_id: str
    subscription: str
    shard: int
    expected: int
    offset: int

    @classmethod
    def read(cls, data):
        return cls(inputs.identity(data.get('request_id')), inputs.name(data.get('subscription')),
                   inputs.shard_number(data.get('shard')),
                   inputs.integer(data.get('expected_revision'), 0, LIMIT),
                   inputs.integer(data.get('offset'), 1, LIMIT))

    def require_match(self, saved):
        if (self.subscription, self.shard, self.offset, self.expected + 1,
                None, None) != (saved['subscription'], saved['shard'], saved['offset_value'], saved['revision'],
                                saved.get('range_start'), saved.get('range_end')):
            raise Rejection('request_identity_conflict')

    def check_revision(self, current):
        if self.expected != current['revision']:
            raise Rejection('revision_conflict', current=current)

    def next_revision(self):
        return self.expected + 1

    def receipt_offsets(self, watermark):
        # The point target remains the receipt's historical target.
        return self.offset, None, None


@dataclass(frozen=True)
class RangeIntent:
    """Range confirmation: the consumer completed the inclusive span
    ``[range_start, range_end]`` of a shard."""

    request_id: str
    subscription: str
    shard: int
    expected: int
    range_start: int
    range_end: int

    @classmethod
    def read(cls, data):
        start = inputs.integer(data.get('range_start'), 1, LIMIT)
        end = inputs.integer(data.get('range_end'), 1, LIMIT)
        if end < start:
            raise Rejection('invalid_range', 400)
        return cls(inputs.identity(data.get('request_id')), inputs.name(data.get('subscription')),
                   inputs.shard_number(data.get('shard')),
                   inputs.integer(data.get('expected_revision'), 0, LIMIT), start, end)

    def require_match(self, saved):
        if (self.subscription, self.shard, self.expected + 1,
                self.range_start, self.range_end) != (
                saved['subscription'], saved['shard'], saved['revision'],
                saved.get('range_start'), saved.get('range_end')):
            raise Rejection('request_identity_conflict')

    def check_revision(self, current):
        if self.expected != current['revision']:
            raise Rejection('revision_conflict', current=current)

    def next_revision(self):
        return self.expected + 1

    def receipt_offsets(self, watermark):
        # The receipt keeps the proven range; offset_value records the
        # contiguous watermark in effect after the range was absorbed.
        return watermark, self.range_start, self.range_end


def read_intent(data):
    has_start = data.get('range_start') is not None
    has_end = data.get('range_end') is not None
    if has_start or has_end:
        if 'offset' in data:
            raise Rejection('ambiguous_confirm_mode', 400)
        return RangeIntent.read(data)
    return Intent.read(data)
