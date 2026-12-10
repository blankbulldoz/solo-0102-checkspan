from contextlib import contextmanager
from threading import Condition


class Gate:
    def __init__(self):
        self.condition = Condition()
        self.inflight = 0
        self.closing = False

    @contextmanager
    def request(self):
        with self.condition:
            self.condition.wait_for(lambda: not self.closing)
            self.inflight += 1
        try:
            yield
        finally:
            with self.condition:
                self.inflight -= 1
                self.condition.notify_all()

    @contextmanager
    def fence(self, timeout):
        with self.condition:
            self.closing = True
            done = self.condition.wait_for(lambda: self.inflight == 0, timeout=timeout)
        try:
            yield done
        finally:
            with self.condition:
                self.closing = False
                self.condition.notify_all()
