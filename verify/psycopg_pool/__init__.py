class PoolTimeout(Exception):
    pass


class ConnectionPool:  # pragma: no cover - replaced by FakeStores in tests
    def __init__(self, *args, **kwargs):
        raise RuntimeError('ConnectionPool is unavailable in the offline verify harness')

    def open(self):
        pass

    def connection(self):
        raise RuntimeError('not available offline')
