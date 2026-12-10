"""Minimal psycopg stubs for offline verification (not used in the container)."""


class Error(Exception):
    pass


class PoolTimeout(Exception):
    pass


class dict_row(dict):
    pass
