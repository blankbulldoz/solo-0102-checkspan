import os
from pathlib import Path

SIDES = ('east', 'west')
BOARD_FILE = Path(os.getenv('SPAN_BOARD', 'board.db'))
BROKER_URL = os.getenv('SPAN_BROKER', 'redis://localhost:6379/0')
WEB_ROOT = Path(__file__).resolve().parent.parent / 'web'
SQL_ROOT = WEB_ROOT.parent / 'sql'


def peer(side):
    return SIDES[1] if side == SIDES[0] else SIDES[0]
