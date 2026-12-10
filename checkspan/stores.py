import os

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from .config import SIDES, SQL_ROOT


class Stores:
    def __init__(self):
        self.pools = {side: ConnectionPool(os.environ[f'SPAN_{side.upper()}'], open=False,
                                          min_size=1, max_size=36, timeout=1,
                                          kwargs={'row_factory': dict_row,
                                                  'options': '-c statement_timeout=1600'})
                      for side in SIDES}
        for pool in self.pools.values():
            pool.open()

    def connection(self, side):
        return self.pools[side].connection()

    def bootstrap(self):
        for side in SIDES:
            with self.connection(side) as conn:
                for script in ('position.sql', 'receipt.sql', 'rollback.sql'):
                    conn.execute((SQL_ROOT / script).read_text())
