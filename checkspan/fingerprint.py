import hashlib
import json


def digest(rows):
    code = hashlib.sha256()
    for row in rows:
        code.update(json.dumps(row, sort_keys=True, separators=(',', ':')).encode())
        code.update(b'\n')
    return code.hexdigest()
