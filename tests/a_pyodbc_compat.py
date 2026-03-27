import pyodbc
import zodbc as pyodbc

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
