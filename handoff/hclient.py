"""恢复演练专用 HTTP 客户端：正常往返 + 发完即 RST 丢开应答。"""
import json
import socket
import struct
from http.client import HTTPConnection
from time import perf_counter, time_ns

HOST, PORT = '127.0.0.1', 8080


def call(path, body=None, timeout=8):
    raw = None if body is None else json.dumps(body, separators=(',', ':'))
    conn = HTTPConnection(HOST, PORT, timeout=timeout)
    start, begin = perf_counter(), time_ns() // 1000
    try:
        conn.request('GET' if raw is None else 'POST', path, raw,
                     {'Content-Type': 'application/json'} if raw else {})
        resp = conn.getresponse()
        content = resp.read()
        data = json.loads(content) if 'application/json' in resp.getheader('Content-Type', '') else content.decode()
        return {'status': resp.status, 'data': data,
                'clock': {'start_us': begin, 'end_us': time_ns() // 1000,
                          'ms': round((perf_counter() - start) * 1000, 3)}}
    except (OSError, ValueError, ConnectionError) as error:
        return {'status': 0, 'data': {'error': str(error)},
                'clock': {'start_us': begin, 'end_us': time_ns() // 1000,
                          'ms': round((perf_counter() - start) * 1000, 3)}}
    finally:
        conn.close()


def ok(path, body=None):
    out = call(path, body)
    if out['status'] != 200:
        raise RuntimeError(f'{path} -> {out["status"]} {out["data"]}')
    return out['data'], out['clock']


def abort_rst(body, malformed_raw=None):
    """建立连接、发完请求体后立刻置 SO_LINGER 关闭（RST），绝不读取应答。

    客户端因此没有任何应答证据；服务端是否落地只能靠事后回查确认。
    返回客户端侧自己能留下的全部痕迹（发送时钟 + 发送的正文）。
    """
    if malformed_raw is not None:
        payload = malformed_raw
    else:
        payload = json.dumps(body, separators=(',', ':')).encode()
    begin = time_ns() // 1000
    start = perf_counter()
    sock = socket.socket()
    sock.settimeout(5)
    sock.connect((HOST, PORT))
    # linger on close -> 直接 RST，不走优雅 FIN，模拟客户端断线丢开应答
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
    head = (f'POST /span/confirm HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n'
            f'Content-Length: {len(payload)}\r\nConnection: close\r\n\r\n').encode()
    sock.sendall(head + payload)
    end = time_ns() // 1000
    sock.close()
    return {'client_outcome': 'rst_aborted_no_response',
            'sent_body': body if malformed_raw is None else {'_raw': malformed_raw.decode('utf-8', 'replace')},
            'clock': {'start_us': begin, 'end_us': end, 'ms': round((perf_counter() - start) * 1000, 3)}}


def lookup_receipt(request_id):
    return call('/span/receipt/' + request_id)


def lookup_position(subscription, shard, limit=20):
    return call(f'/span/position/{subscription}/{shard}?limit={limit}')


def watch():
    return ok('/span/watch')[0]


def inventory(side, limit=10000):
    return ok(f'/span/inventory/{side}?limit={limit}')[0]
