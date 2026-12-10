import json
import logging
from http.server import BaseHTTPRequestHandler
from urllib.parse import urlsplit

from psycopg import Error
from psycopg_pool import PoolTimeout

from .config import WEB_ROOT
from .errors import Rejection

ASSETS = {'/': 'desk.html', '/desk.css': 'desk.css', '/desk.js': 'desk.js', '/panels.js': 'panels.js',
          '/wire.js': 'wire.js'}
MEDIA = {'html': 'text/html', 'css': 'text/css', 'js': 'text/javascript'}


class Handler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def send_bytes(self, status, raw, media):
        self.send_response(status)
        self.send_header('Content-Type', media + '; charset=utf-8')
        self.send_header('Content-Length', str(len(raw)))
        self.send_header('Cache-Control', 'no-store')
        self.send_header('X-Content-Type-Options', 'nosniff')
        self.end_headers()
        self.wfile.write(raw)

    def json(self, status, payload):
        self.send_bytes(status, json.dumps(payload, ensure_ascii=False).encode(), 'application/json')

    def read_body(self):
        raw_size = self.headers.get('Content-Length', '')
        if not raw_size.isascii() or not raw_size.isdecimal() or len(raw_size) > 5 or not 0 < int(raw_size) <= 8192:
            self.close_connection = True
            raise Rejection('invalid_length', 400)
        try:
            data = json.loads(self.rfile.read(int(raw_size)).decode('utf-8'))
        except (ValueError, UnicodeError, RecursionError) as error:
            raise Rejection('invalid_json', 400) from error
        if not isinstance(data, dict):
            raise Rejection('invalid_json', 400)
        return data

    def serve(self, post=False):
        try:
            if post:
                self.json(200, self.server.api.post(self.path, self.read_body()))
            else:
                path = urlsplit(self.path).path
                if path in ASSETS:
                    asset = WEB_ROOT / ASSETS[path]
                    self.send_bytes(200, asset.read_bytes(), MEDIA[asset.suffix[1:]])
                else:
                    self.json(200, self.server.api.get(self.path))
        except Rejection as rejection:
            self.json(rejection.status, rejection.payload())
        except (Error, PoolTimeout):
            logging.exception('store unavailable')
            self.json(503, {'error': 'store_unavailable'})
        except (ConnectionError, TimeoutError):
            self.close_connection = True
        except Exception:
            # A single sampling or control hiccup must not drop the shared connection.
            logging.exception('unhandled request error')
            try:
                self.json(500, {'error': 'internal_error'})
            except OSError:
                self.close_connection = True

    def do_GET(self):
        self.serve()

    def do_POST(self):
        if self.headers.get_content_type() != 'application/json':
            self.close_connection = True
            self.json(415, {'error': 'expected_json'})
            return
        self.serve(post=True)

    def log_message(self, fmt, *args):
        if len(args) > 1 and str(args[1]) not in ('200', '409'):
            super().log_message(fmt, *args)
