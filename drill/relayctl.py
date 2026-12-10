"""Start or stop the local Redis TCP relay that carries mirror messages.

The relay itself is environment specific; this wrapper only needs to know where
it lives. Defaults match the managed rehearsal runtime:

    SPAN_RUNTIME_DIR   default /tmp/checkspan-runtime
    SPAN_RELAY_PYTHON  default $SPAN_RUNTIME_DIR/venv/bin/python
    SPAN_RELAY_SCRIPT  default $SPAN_RUNTIME_DIR/redis_relay.py
    SPAN_RELAY_PORT    default 16379

``up`` starts the relay if the port is closed, ``down`` stops it and waits for
the port to close. ``drill.scene`` calls it through ``SPAN_RELAY_CTL``.
"""
import os
import signal
import socket
import subprocess
import sys
import time

RUNTIME = os.getenv('SPAN_RUNTIME_DIR', '/tmp/checkspan-runtime')
PYTHON = os.getenv('SPAN_RELAY_PYTHON', os.path.join(RUNTIME, 'venv/bin/python'))
SCRIPT = os.getenv('SPAN_RELAY_SCRIPT', os.path.join(RUNTIME, 'redis_relay.py'))
PORT = int(os.getenv('SPAN_RELAY_PORT', '16379'))
PIDFILE = os.path.join(RUNTIME, 'relay.pid')
LOG = os.path.join(RUNTIME, 'relay.log')


def listening(host='127.0.0.1', port=PORT):
    try:
        with socket.create_connection((host, port), 0.2):
            return True
    except OSError:
        return False


def up():
    if listening():
        print('already-listening')
        return
    with open(LOG, 'a') as log:
        proc = subprocess.Popen([PYTHON, SCRIPT], cwd=RUNTIME, stdout=log,
                                stderr=subprocess.STDOUT, start_new_session=True)
    for _ in range(100):
        if listening():
            with open(PIDFILE, 'w') as handle:
                handle.write(str(proc.pid))
            print(proc.pid)
            return
        time.sleep(0.05)
    raise SystemExit('relay did not start')


def down():
    if not listening():
        print('already-down')
        return
    try:
        with open(PIDFILE) as handle:
            os.kill(int(handle.read().strip()), signal.SIGTERM)
    except (FileNotFoundError, ProcessLookupError, ValueError):
        pass
    for _ in range(100):
        if not listening():
            print('stopped')
            return
        subprocess.run(['pkill', '-f', os.path.basename(SCRIPT)], check=False)
        time.sleep(0.05)
    raise SystemExit('relay still listening')


if __name__ == '__main__':
    {'up': up, 'down': down}[sys.argv[1]]()
