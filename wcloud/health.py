import os
import sqlite3
import time
from contextlib import closing


def main():
    path = os.environ.get('DB_PATH', '/data/monitor.sqlite3')
    with closing(sqlite3.connect(f'file:{path}?mode=ro', uri=True, timeout=2)) as db:
        row = db.execute("SELECT value FROM meta WHERE key='heartbeat'").fetchone()
        if not row or not 0 <= time.time() - float(row[0]) < 90:
            raise SystemExit(1)


if __name__ == '__main__':
    main()
