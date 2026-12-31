import sqlite3
from contextlib import closing

import pytest

from failover.snapshots import snapshot


def test_a_snapshot_closes_its_connections(tmp_path, monkeypatch):
    path, opened, connect = tmp_path / "main.db", [], sqlite3.connect
    with closing(connect(path)) as db, db:
        db.execute("CREATE TABLE t (n INTEGER)")

    def recorded(*args, **kwargs):
        opened.append(connect(*args, **kwargs))
        return opened[-1]

    monkeypatch.setattr(sqlite3, "connect", recorded)
    assert snapshot(path)
    assert len(opened) == 2
    for connection in opened:
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            connection.execute("SELECT 1")
