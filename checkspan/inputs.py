import re

from .errors import Rejection

SUBSCRIPTION = re.compile(r'[a-z][a-z0-9-]{0,39}')
REQUEST = re.compile(r'[A-Za-z0-9][A-Za-z0-9_.:-]{0,95}')


def name(value):
    if not isinstance(value, str) or not SUBSCRIPTION.fullmatch(value):
        raise Rejection('invalid_subscription', 400)
    return value


def identity(value):
    if not isinstance(value, str) or not REQUEST.fullmatch(value):
        raise Rejection('invalid_request_id', 400)
    return value


def integer(value, minimum, maximum):
    if type(value) is not int or not minimum <= value <= maximum:
        raise Rejection('invalid_integer', 400, minimum=minimum, maximum=maximum)
    return value


def shard_number(value):
    return integer(value, 0, 9999)


def route_shard(value):
    if not re.fullmatch(r'[0-9]{1,4}', value):
        raise Rejection('invalid_shard', 400)
    return shard_number(int(value))
