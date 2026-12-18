"""Shared fixtures."""
import sqlite3

import pytest

ORCHESTRAS = 3


@pytest.fixture
def singleton_groups_db(tmp_path):
    """Every orchestra has exactly one performance, as on Spider's `orchestra`.

    A reference such as `HAVING COUNT(*) > 1` returns no rows here, and no
    update, deletion or NULL can change that -- only a new row can grow a group.
    """
    path = tmp_path / "groups.db"
    conn = sqlite3.connect(path)
    conn.executescript("""
        CREATE TABLE orchestra (Orchestra_ID INTEGER PRIMARY KEY, Name TEXT);
        CREATE TABLE performance (
            Performance_ID INTEGER PRIMARY KEY,
            Orchestra_ID INTEGER REFERENCES orchestra(Orchestra_ID));
    """)
    for k in range(1, ORCHESTRAS + 1):
        conn.execute("INSERT INTO orchestra VALUES (?, ?)", (k, "Orchestra %d" % k))
        conn.execute("INSERT INTO performance VALUES (?, ?)", (k, k))
    conn.commit()
    conn.close()
    return str(path)


@pytest.fixture
def extra_join_db(tmp_path):
    """Singers, the performances some of them gave, and reviews of those.

    Joining `performance` drops the singers who never performed, as on
    Spider's `concert_singer`. A review refers to a performance, so emptying
    `performance` is valid only once `review` is empty too.
    """
    path = tmp_path / "singers.db"
    conn = sqlite3.connect(path)
    conn.executescript("""
        CREATE TABLE singer (id INTEGER PRIMARY KEY, country TEXT, age INTEGER);
        CREATE TABLE performance (
            id INTEGER PRIMARY KEY, singer_id INTEGER REFERENCES singer(id));
        CREATE TABLE review (
            id INTEGER PRIMARY KEY, performance_id INTEGER REFERENCES performance(id));
        INSERT INTO singer VALUES (1, 'France', 25), (2, 'France', 30),
                                  (3, 'US', 18), (4, 'UK', 40);
        INSERT INTO performance VALUES (1, 1), (2, 3);
        INSERT INTO review VALUES (1, 1), (2, 2);
    """)
    conn.commit()
    conn.close()
    return str(path)


@pytest.fixture
def junction_db(tmp_path):
    """A junction table keyed on both columns, each student liking one friend.

    Copying a row under fresh values for *both* key columns starts a new group
    and breaks the foreign keys; growing a group means keeping one key column
    and moving the other to a value that already exists.
    """
    path = tmp_path / "likes.db"
    conn = sqlite3.connect(path)
    conn.executescript("""
        CREATE TABLE friend (id INTEGER PRIMARY KEY, name TEXT);
        CREATE TABLE likes (
            student_id INTEGER REFERENCES friend(id),
            liked_id INTEGER REFERENCES friend(id),
            PRIMARY KEY (student_id, liked_id));
    """)
    for k in range(1, ORCHESTRAS + 1):
        conn.execute("INSERT INTO friend VALUES (?, ?)", (k, "Friend %d" % k))
    for k in range(1, ORCHESTRAS + 1):
        conn.execute("INSERT INTO likes VALUES (?, ?)", (k, k % ORCHESTRAS + 1))
    conn.commit()
    conn.close()
    return str(path)
