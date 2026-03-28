import zodbc as pyodbc
import pyodbc

import os
from collections.abc import Iterator
from decimal import Decimal
from datetime import date, time, datetime
from functools import lru_cache
import pytest


CNXNSTR = os.environ.get("ODBC_CONSTR", "DSN=pyodbc-sqlserver")


def connect(autocommit=False, attrs_before=None):
    return pyodbc.connect(CNXNSTR, autocommit=autocommit, attrs_before=attrs_before)


@pytest.fixture
def cursor() -> Iterator[pyodbc.Cursor]:
    cnxn = connect()
    cur = cnxn.cursor()

    cur.execute("drop table if exists t1")
    cur.execute("drop table if exists t2")
    cur.execute("drop table if exists t3")
    cnxn.commit()

    yield cur

    if not cnxn.closed:
        cur.close()
        cnxn.close()


def test_row_cursor_description(cursor: pyodbc.Cursor):
    cursor.execute("select 1 [a]")
    (row,) = cursor.fetchall()
    assert len(row) == 1
    assert row.a == 1
    assert row[0] == 1
    assert row.cursor_description[0][0] == "a"

    (row,) = cursor.execute("select 1 [cursor_description]").fetchall()
    assert row.cursor_description == 1
    assert repr(row.__class__).startswith("<class '")
    assert repr(row.__class__).endswith("Row'>")

    (row,) = cursor.execute("select 1 [__class__]").fetchall()
    assert row.__class__ == 1

    (row,) = cursor.execute("select 1 [_name_to_index]").fetchall()
    assert row._name_to_index == 1

    with pytest.raises(AttributeError, match=".*Row' object has no attribute 'asdf'"):
        row.asdf

    (row,) = cursor.execute("select 1 [a s d f]").fetchall()
    assert getattr(row, "a s d f") == 1
    with pytest.raises(AttributeError, match=".*Row' object has no attribute.*"):
        assert getattr(row, "a_s_d_f") == 1


def test_cursor_messages_with_print(cursor: pyodbc.Cursor):
    """
    Ensure the Cursor.messages attribute is handled correctly with a simple PRINT statement.
    """
    assert not cursor.messages

    # ascii / extended ascii / unicode / beyond BMP unicode
    for msg in ("hello world", "a \xeb a", "b \u0394 b", "c \U0001f31c c"):
        cursor.execute(f"PRINT N'{msg}'")  # note, unicode literal
        messages = cursor.messages
        assert isinstance(messages, list)
        assert len(messages) == 1
        assert isinstance(messages[0], tuple)
        assert len(messages[0]) == 2
        assert isinstance(messages[0][0], str)
        assert isinstance(messages[0][1], str)
        assert messages[0][0] == "[01000] (0)"
        assert messages[0][1].endswith(msg)
        assert messages[0] == (
            "[01000] (0)",
            f"[Microsoft][ODBC Driver 18 for SQL Server][SQL Server]{msg}",
        )

    # maximum size message
    # SQL Server PRINT statements are never more than 8000 characters
    # https://docs.microsoft.com/en-us/sql/t-sql/language-elements/print-transact-sql#remarks
    msg = "ABCDEFGH" * 1000
    cursor.execute(f"PRINT '{msg}'")  # note, plain ascii literal
    messages = cursor.messages
    assert len(messages) == 1
    assert messages[0][1].endswith(msg)
    assert messages[0] == (
        "[01000] (0)",
        f"[Microsoft][ODBC Driver 18 for SQL Server][SQL Server]{msg}",
    )


def test_cursor_messages_with_fast_executemany(cursor: pyodbc.Cursor):
    """
    Ensure the Cursor.messages attribute is set with fast_executemany=True.
    """
    cursor.execute("create table t2(id1 int, id2 int)")
    cursor.commit()

    cursor.fast_executemany = True
    cursor.executemany(
        "print 'hello';insert into t2(id1, id2) values (?, ?)",
        [(10, 11), (20, 21)],
    )
    assert len(cursor.messages) == 2
    assert all(m[1].endswith("hello") for m in cursor.messages)
    assert cursor.messages[0] == (
        "[01000] (0)",
        "[Microsoft][ODBC Driver 18 for SQL Server][SQL Server]hello",
    )
    assert cursor.messages[1] == (
        "[01000] (0)",
        "[Microsoft][ODBC Driver 18 for SQL Server][SQL Server]hello",
    )


# def test_slices(cursor: pyodbc.Cursor):
#     cursor.execute("select 1 [a], 2 [b], 3 [c]")
#     (row,) = cursor.fetchall()
#     assert row[0:2] == (1, 2)
#     assert type(row[:]) is type(row)
#     assert type(row[0:2]) is tuple
#     assert row[1:3] == (2, 3)
#     assert row[:-1] == (1, 2, 3)
#     assert row[0:3] == (1, 2, 3)
#     assert row[:] is row


def test_invalid_param(cursor: pyodbc.Cursor):
    with pytest.raises(pyodbc.Error, match="Invalid parameter type."):
        cursor.execute("select ? [a]", [{1, 2, 3}])



def test_sets_execute(cursor: pyodbc.Cursor):
    # Only lists and tuples are allowed.
    cursor.execute("create table t1 (word varchar (100))")

    words = {'a', 'vbv', 'c'}

    with pytest.raises(pyodbc.ProgrammingError):
        cursor.execute("insert into t1 (word) values (?)", words)

    # cursor.fast_executemany = True
    # cursor.executemany("insert into t1 (word) values (?)", words)
    with pytest.raises(pyodbc.ProgrammingError):
        cursor.executemany("insert into t1 (word) values (?)", words)
