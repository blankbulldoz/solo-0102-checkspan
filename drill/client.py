import json
import os
from http.client import HTTPConnection
from time import perf_counter, time_ns
from urllib.parse import urlsplit


class Client:
    def __init__(self, timeout=4):
        url = urlsplit(os.getenv('SPAN_URL', 'http://127.0.0.1:8102'))
        self.connection = HTTPConnection(url.hostname, url.port, timeout=timeout)

    def close(self):
        self.connection.close()

    def call(self, path, body=None):
        raw = None if body is None else json.dumps(body, separators=(',', ':'))
        start, begin = perf_counter(), time_ns() // 1000
        try:
            self.connection.request('GET' if raw is None else 'POST', path, raw,
                                    {'Content-Type': 'application/json'} if raw else {})
            response = self.connection.getresponse()
            content = response.read()
            data = json.loads(content) if 'application/json' in response.getheader('Content-Type', '') else content.decode()
            return response.status, data, {'start_us': begin, 'end_us': time_ns() // 1000,
                                          'ms': round((perf_counter() - start) * 1000, 3)}
        except (OSError, ValueError, ConnectionError) as error:
            self.close()
            return 0, {'error': str(error)}, {'start_us': begin, 'end_us': time_ns() // 1000,
                                               'ms': round((perf_counter() - start) * 1000, 3)}

    def ok(self, path, body=None):
        code, data, _ = self.call(path, body)
        if code != 200:
            raise RuntimeError(f'{path} returned {code}: {data}')
        return data
