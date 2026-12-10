"""把 east/west/exchange/board 重置为干净初始状态，并重启网关与镜写进程。"""
import os
import signal
import subprocess
import time
from pathlib import Path

import psycopg
import redis

RT = Path(os.environ.get('SPAN_RUNTIME_DIR', '/tmp/checkspan-runtime'))
PY = str(RT / 'venv' / 'bin' / 'python')
BOARD = RT / 'board.db'
RUNDIR = RT / 'run'
RUNDIR.mkdir(parents=True, exist_ok=True)


def stop_pid(name):
    f = RUNDIR / f'{name}.pid'
    if f.exists():
        try:
            os.kill(int(f.read_text().strip()), signal.SIGTERM)
        except ProcessLookupError:
            pass
        f.unlink(missing_ok=True)


def start(name, module, logname, readonly_board=False):
    env = os.environ | {'SPAN_BOARD': str(BOARD), 'SPAN_URL': 'http://127.0.0.1:8080'}
    log = open(RUNDIR / logname, 'ab')
    proc = subprocess.Popen([PY, '-m', module], cwd='/workspace', env=env,
                            stdout=log, stderr=log, start_new_session=True)
    (RUNDIR / f'{name}.pid').write_text(str(proc.pid))
    return proc.pid


def main():
    stop_pid('worker')
    stop_pid('gateway')
    time.sleep(1.0)

    for side in ('EAST', 'WEST'):
        with psycopg.connect(os.environ[f'SPAN_{side}']) as conn:
            conn.execute('TRUNCATE confirmations, positions RESTART IDENTITY')
            conn.commit()
            print(side, conn.execute('SELECT count(*) FROM confirmations').fetchone()[0], 'receipts left')

    broker = redis.from_url(os.environ['SPAN_BROKER'])
    for key in broker.keys('checkspan:*'):
        broker.delete(key)
    print('redis keys after flush:', broker.keys('*'))

    BOARD.unlink(missing_ok=True)
    gw = start('gateway', 'checkspan.server', 'gateway.log')
    time.sleep(1.5)
    wk = start('worker', 'checkspan.mirrorworker', 'mirrorworker.log')
    time.sleep(2.0)

    import urllib.request
    with urllib.request.urlopen('http://127.0.0.1:8080/health', timeout=5) as r:
        print('health:', r.read().decode())
    print('gateway pid', gw, 'worker pid', wk)


if __name__ == '__main__':
    main()
