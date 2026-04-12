import typing
import _zodbc  # type: ignore
from enum import IntEnum
from collections.abc import Sequence
import datetime
from decimal import Decimal
import uuid

try:
    # TODO wth is happening if we don't do this
    # Inconsistency detected by ld.so: ../elf/dl-tls.c: 1199: _dl_add_to_slotinfo: Assertion `idx == 0' failed!
    import pyarrow
except ImportError:
    pass

native_uuid: bool = False
version: str = "0.9.3"
lowercase: bool = False


def _is_valid_row_type(row: typing.Any) -> bool:
    return isinstance(row, Sequence) and not isinstance(row, (str, bytes))


class ArrowTVPType:
    table_name: str
    schema_name: str | None

    @classmethod
    def from_name(
        cls, table_name: str, schema_name: str | None = None
    ) -> "ArrowTVPType":
        self = cls()
        self.table_name = table_name
        self.schema_name = schema_name
        return self


class ArrowTVP:
    _type: ArrowTVPType
    _batch: "pyarrow.RecordBatch"
    _batch_schema: typing.Any
    _batch_array: typing.Any

    def __init__(self, T: ArrowTVPType, batch: "pyarrow.RecordBatch") -> None:
        self._type = T
        self._batch = batch
        self._batch_schema, self._batch_array = typing.cast(
            tuple[typing.Any, typing.Any],
            typing.cast(typing.Any, batch).__arrow_c_array__(),
        )


class Datetime2_7_Fetch(IntEnum):
    micro = 1
    string = 2
    nano = 3


class Row(tuple[typing.Any]):
    cursor_description: list[tuple[str, None, None, None, None, None, None]]
    _name_to_index: dict[str, int]

    def __getattribute__(self, name: str) -> typing.Any:
        _name_to_index = object.__getattribute__(self, "_name_to_index")
        try:
            index = _name_to_index[name]
        except KeyError:
            return object.__getattribute__(self, name)
        else:
            return self[index]


class Connection:
    def __init__(self, constr: str, autocommit: bool = False) -> None:
        self._con = _zodbc.connect(
            constr,
            autocommit,
            {
                "errors": {
                    "Error": Error,
                    "DatabaseError": DatabaseError,
                    "DataError": DataError,
                    "OperationalError": OperationalError,
                    "IntegrityError": IntegrityError,
                    "InternalError": InternalError,
                    "InterfaceError": InterfaceError,
                    "ProgrammingError": ProgrammingError,
                    "NotSupportedError": NotSupportedError,
                },
                "class_constructors": {
                    "datetime": datetime.datetime,
                    "date": datetime.date,
                    "time": datetime.time,
                    "timezone": datetime.timezone,
                    "timedelta": datetime.timedelta,
                    "decimal": Decimal,
                    "uuid": uuid.UUID,
                    "int": int,
                    "str": str,
                    "bytes": bytes,
                    "bool": bool,
                    "float": float,
                },
                "row_factory": Row,
            },
        )

    @property
    def autocommit(self) -> bool:
        return typing.cast(bool, _zodbc.getAutocommit(self._con))

    @autocommit.setter
    def autocommit(self, value: bool) -> None:
        _zodbc.setAutocommit(self._con, value)

    @property
    def timeout(self) -> int:
        return typing.cast(int, _zodbc.getTimeout(self._con))

    @timeout.setter
    def timeout(self, value: int) -> None:
        _zodbc.setTimeout(self._con, value)

    def cursor(
        self, datetime2_7_fetch: Datetime2_7_Fetch = Datetime2_7_Fetch.micro
    ) -> "Cursor":
        """
        Create a new cursor object.
        """
        return Cursor(self, datetime2_7_fetch)

    def getinfo_named(self, info_type: str) -> str | int | bool:
        """
        Get information about the connection.
        If a nonsensical info_type is given, the error message contains a list of valid options.
        See the odbc documentation for SQLGetInfo for details about the individual options.
        The official parameter names are different from the ones accepted by info_type.
        For example, "SQL_DBMS_NAME" is the official name, but only "dbms_name" is valid here.
        """
        return typing.cast(str | int | bool, _zodbc.getinfo_named(self._con, info_type))

    def getinfo(self, info_type: int) -> str | int | bool:
        """
        Get information about the connection.
        Example usage: connection.getinfo(zodbc.SQL_DBMS_NAME)
        See the odbc documentation for SQLGetInfo for details about the individual options.
        """
        return typing.cast(str | int | bool, _zodbc.getinfo(self._con, info_type))

    def commit(self) -> None:
        _zodbc.commit(self._con)

    def rollback(self) -> None:
        _zodbc.rollback(self._con)

    def __enter__(self) -> "Connection":
        return self

    def __exit__(self, exc_type: typing.Any, *_: typing.Any) -> None:
        if exc_type is not None:
            self.rollback()
        else:
            self.commit()

    @property
    def closed(self) -> bool:
        if self._con is None:
            return True
        return typing.cast(bool, _zodbc.con_closed(self._con))

    def close(self) -> None:
        try:
            _zodbc.con_close(self._con)
        finally:
            self._con = None

    def execute(self, query: str, *params: typing.Any) -> "Cursor":
        """
        Execute a SQL query and return a cursor with the results.
        """
        return self.cursor().execute(query, *params)

    def setdecoding(self, *args: typing.Any, **kwargs: typing.Any) -> None:
        """
        Does nothing. Correct decoding is handled automatically.
        """
        pass

    def setencoding(self, *args: typing.Any, **kwargs: typing.Any) -> None:
        """
        Does nothing. Correct encoding is handled automatically.
        """
        pass


def connect(
    constr: str,
    autocommit: bool = False,
    attrs_before: dict[str, typing.Any] | None = None,
) -> Connection:
    """
    Connect to a database using the given connection string.
    """
    if attrs_before is not None:
        raise NotImplementedError("attrs_before must be None")
    return Connection(constr, autocommit)


class Cursor:
    fast_executemany: bool = False
    messages: list[tuple[str, str]] = []

    def __init__(
        self,
        con: Connection,
        datetime2_7_fetch: Datetime2_7_Fetch = Datetime2_7_Fetch.micro,
    ):
        self.connection = con
        self._cursor = _zodbc.cursor(con._con, datetime2_7_fetch)

    def close(self) -> None:
        try:
            _zodbc.cur_deinit(self._cursor)
        finally:
            self._cursor = None

    def execute(
        self,
        query: str,
        *params: typing.Any,
    ) -> "Cursor":
        """
        Execute a SQL query.
        """
        if len(params) == 1 and _is_valid_row_type(params[0]):
            params_norm = params[0]
        else:
            params_norm = params
        self.messages.clear()
        _zodbc.execute(self._cursor, query, params_norm, self.messages)
        return self

    def executemany_arrow(self, query: str, batch: "pyarrow.RecordBatch") -> "Cursor":
        """
        Execute a SQL query.
        """
        self.messages.clear()
        _zodbc.executemany_arrow(
            self._cursor,
            query,
            *typing.cast(
                tuple[typing.Any, typing.Any],
                typing.cast(typing.Any, batch).__arrow_c_array__(),
            ),
            self.messages,
        )
        return self

    def executemany(
        self, query: str, params: typing.Iterable[typing.Sequence[typing.Any]]
    ) -> None:
        def params_gen() -> typing.Generator[typing.Sequence[typing.Any], None, None]:
            for param in params:
                if not _is_valid_row_type(param):
                    raise ProgrammingError("Invalid parameter type")
                yield param

        params_iter = params_gen()

        if self.fast_executemany:
            import pyarrow

            try:
                columns = list(list(i) for i in zip(*params_iter, strict=True))
            except ValueError as e:
                raise ProgrammingError(*e.args) from None
            try:
                batch = pyarrow.RecordBatch.from_pydict(
                    {f"col{i_col}": col for i_col, col in enumerate(columns)}
                )
            except pyarrow.ArrowInvalid as e:
                raise Error(*e.args) from None

            self.executemany_arrow(query, batch)
        else:
            for param in params_iter:
                self.execute(query, param)

    def arrow_batch(self, batch_size: int = 8192) -> "pyarrow.RecordBatch":
        """
        Fetch a single pyarrow Record Batch of the specified size from the
        query result set.

        Args:
            batch_size: Maximum number of rows to fetch in the Record Batch.

        Returns:
            A pyarrow RecordBatch object containing up to batch_size rows.
        """
        import pyarrow

        assert batch_size >= 0
        return pyarrow.RecordBatch._import_from_c_capsule(
            *_zodbc.arrow_batch(self._cursor, batch_size)
        )

    def arrow(self, batch_size: int = 8192) -> "pyarrow.Table":
        """
        Fetch the entire result as a pyarrow Table.

        Args:
            batch_size: Size of the Record Batches which make up the Table.

        Returns:
            A pyarrow Table containing all remaining rows from the result set.
        """
        import pyarrow

        assert batch_size > 0
        batches: list["pyarrow.RecordBatch"] = []
        while True:
            batch = self.arrow_batch(batch_size)
            if batch.num_rows < batch_size:
                if not batches or batch.num_rows > 0:
                    batches.append(batch)
                break
            batches.append(batch)
        return pyarrow.Table.from_batches(batches, schema=batches[0].schema)

    def arrow_reader(self, batch_size: int = 8192) -> "pyarrow.RecordBatchReader":
        """
        Fetch the result as a pyarrow RecordBatchReader, which yields Record
        Batches of the specified size until the current result set is
        exhausted.

        Args:
            batch_size: Size of the Record Batches produced by the reader.

        Returns:
            A pyarrow RecordBatchReader for the result set.
        """
        import pyarrow

        assert batch_size > 0
        # Fetch schema without advancing cursor
        schema_batch = self.arrow_batch(0)
        schema = schema_batch.schema

        def batch_generator():
            while (batch := self.arrow_batch(batch_size)).num_rows > 0:
                yield batch

        return pyarrow.RecordBatchReader.from_batches(schema, batch_generator())

    def fetchtuples(self, n: int | None = None) -> list[tuple[typing.Any]]:
        return typing.cast(
            list[tuple[typing.Any]], _zodbc.fetchtuples(self._cursor, n, native_uuid)
        )

    def fetchdicts(self, n: int | None = None) -> list[dict[str, typing.Any]]:
        names = self.column_names
        if names and len(names) != len(set(names)):
            raise ProgrammingError("Column names must be unique to fetch dicts")
        return typing.cast(
            list[dict[str, typing.Any]],
            _zodbc.fetchdicts(self._cursor, n, native_uuid, lowercase),
        )

    def fetchnamed(self, n: int | None = None) -> list[Row]:
        cursor_description = self.description or ()
        _name_to_index = {
            column[0]: index for index, column in enumerate(cursor_description)
        }
        return typing.cast(
            list[Row],
            _zodbc.fetchnamed(
                self._cursor,
                n,
                native_uuid,
                (
                    "cursor_description",
                    "_name_to_index",
                    cursor_description,
                    _name_to_index,
                ),
            ),
        )

    def fetchmany(self, n: int | None = None) -> list[Row]:
        return self.fetchnamed(n)

    def fetchone(self) -> Row | None:
        one = self.fetchmany(1)
        if one:
            return one[0]
        else:
            return None

    def fetchval(self) -> typing.Any:
        # pyodbc compatibility
        one = self.fetchmany(1)
        if one:
            return one[0][0]
        else:
            return None

    def fetchall(self) -> list[Row]:
        return self.fetchmany()

    def __iter__(self) -> "Cursor":
        return self

    def __next__(self) -> Row:
        if row := self.fetchone():
            return row
        else:
            raise StopIteration

    def __enter__(self) -> "Cursor":
        return self

    def __exit__(self, *_: typing.Any) -> None:
        self.close()

    def nextset(self) -> bool:
        self.messages.clear()
        return typing.cast(bool, _zodbc.nextset(self._cursor, self.messages))

    def cancel(self) -> None:
        """
        Cancel the current query. Might block until query finishes if called at an unlucky time.
        """
        _zodbc.cancel(self._cursor)

    def close_cursor(self) -> None:
        """
        Close the current cursor.
        """
        _zodbc.close_cursor(self._cursor)

    @property
    def rowcount(self) -> int:
        """
        Return the number of rows affected by the last operation.
        """
        return typing.cast(int, _zodbc.rowcount(self._cursor))

    @property
    def column_names(self) -> list[str] | None:
        return typing.cast(
            list[str] | None, _zodbc.column_names(self._cursor, lowercase)
        )

    @property
    def description(
        self,
    ) -> list[tuple[str, None, None, None, None, None, None]] | None:
        "Only provides the column names, other fields are None."
        return typing.cast(
            list[tuple[str, None, None, None, None, None, None]] | None,
            _zodbc.description(self._cursor, lowercase),
        )

    @property
    def noscan(self) -> bool:
        return typing.cast(bool, _zodbc.getNoScan(self._cursor))

    @noscan.setter
    def noscan(self, value: bool) -> None:
        _zodbc.setNoScan(self._cursor, value)

    def commit(self) -> None:
        self.connection.commit()

    def skip(self, n_rows: int) -> None:
        _zodbc.skip(self._cursor, n_rows)


def drivers() -> list[str]:
    """
    Return a list of available ODBC drivers.
    """
    return typing.cast(list[str], _zodbc.drivers())


def dataSources() -> dict[str, str]:
    """
    Return a list of available ODBC data sources as (name, description) tuples.
    """
    sources = _zodbc.dataSources()
    return dict(zip(sources.keys, sources.vals))


SQLWCHAR_SIZE = 2
SQL_ACCESSIBLE_PROCEDURES = 20
SQL_ACCESSIBLE_TABLES = 19
SQL_ACCESS_MODE = 101
SQL_ACTIVE_ENVIRONMENTS = 116
SQL_AGGREGATE_FUNCTIONS = 169
SQL_ALTER_DOMAIN = 117
SQL_ALTER_TABLE = 86
SQL_ASYNC_MODE = 10021
SQL_ATTR_ACCESS_MODE = 101
SQL_ATTR_ANSI_APP = 115
SQL_ATTR_AUTOCOMMIT = 102
SQL_ATTR_CURRENT_CATALOG = 109
SQL_ATTR_LOGIN_TIMEOUT = 103
SQL_ATTR_ODBC_CURSORS = 110
SQL_ATTR_QUIET_MODE = 111
SQL_ATTR_TRACE = 104
SQL_ATTR_TRACEFILE = 105
SQL_ATTR_TRANSLATE_LIB = 106
SQL_ATTR_TRANSLATE_OPTION = 107
SQL_ATTR_TXN_ISOLATION = 108
SQL_AUTOCOMMIT = 102
SQL_BATCH_ROW_COUNT = 120
SQL_BATCH_SUPPORT = 121
SQL_BIGINT = -5
SQL_BINARY = -2
SQL_BIT = -7
SQL_BOOKMARK_PERSISTENCE = 82
SQL_CATALOG_LOCATION = 114
SQL_CATALOG_NAME = 10003
SQL_CATALOG_NAME_SEPARATOR = 41
SQL_CATALOG_TERM = 42
SQL_CATALOG_USAGE = 92
SQL_CHAR = 1
SQL_COLLATION_SEQ = 10004
SQL_COLUMN_ALIAS = 87
SQL_CONCAT_NULL_BEHAVIOR = 22
SQL_CONVERT_BIGINT = 53
SQL_CONVERT_BINARY = 54
SQL_CONVERT_BIT = 55
SQL_CONVERT_CHAR = 56
SQL_CONVERT_DATE = 57
SQL_CONVERT_DECIMAL = 58
SQL_CONVERT_DOUBLE = 59
SQL_CONVERT_FLOAT = 60
SQL_CONVERT_FUNCTIONS = 48
SQL_CONVERT_GUID = 173
SQL_CONVERT_INTEGER = 61
SQL_CONVERT_INTERVAL_DAY_TIME = 123
SQL_CONVERT_INTERVAL_YEAR_MONTH = 124
SQL_CONVERT_LONGVARBINARY = 71
SQL_CONVERT_LONGVARCHAR = 62
SQL_CONVERT_NUMERIC = 63
SQL_CONVERT_REAL = 64
SQL_CONVERT_SMALLINT = 65
SQL_CONVERT_TIME = 66
SQL_CONVERT_TIMESTAMP = 67
SQL_CONVERT_TINYINT = 68
SQL_CONVERT_VARBINARY = 69
SQL_CONVERT_VARCHAR = 70
SQL_CONVERT_WCHAR = 122
SQL_CONVERT_WLONGVARCHAR = 125
SQL_CONVERT_WVARCHAR = 126
SQL_CORRELATION_NAME = 74
SQL_CREATE_ASSERTION = 127
SQL_CREATE_CHARACTER_SET = 128
SQL_CREATE_COLLATION = 129
SQL_CREATE_DOMAIN = 130
SQL_CREATE_SCHEMA = 131
SQL_CREATE_TABLE = 132
SQL_CREATE_TRANSLATION = 133
SQL_CREATE_VIEW = 134
SQL_CURRENT_QUALIFIER = 109
SQL_CURSOR_COMMIT_BEHAVIOR = 23
SQL_CURSOR_ROLLBACK_BEHAVIOR = 24
SQL_DATABASE_NAME = 16
SQL_DATA_SOURCE_NAME = 2
SQL_DATA_SOURCE_READ_ONLY = 25
SQL_DATETIME_LITERALS = 119
SQL_DBMS_NAME = 17
SQL_DBMS_VER = 18
SQL_DDL_INDEX = 170
SQL_DECIMAL = 3
SQL_DEFAULT_TXN_ISOLATION = 26
SQL_DESCRIBE_PARAMETER = 10002
SQL_DM_VER = 171
SQL_DOUBLE = 8
SQL_DRIVER_HDESC = 135
SQL_DRIVER_HENV = 4
SQL_DRIVER_HLIB = 76
SQL_DRIVER_HSTMT = 5
SQL_DRIVER_NAME = 6
SQL_DRIVER_ODBC_VER = 77
SQL_DRIVER_VER = 7
SQL_DROP_ASSERTION = 136
SQL_DROP_CHARACTER_SET = 137
SQL_DROP_COLLATION = 138
SQL_DROP_DOMAIN = 139
SQL_DROP_SCHEMA = 140
SQL_DROP_TABLE = 141
SQL_DROP_TRANSLATION = 142
SQL_DROP_VIEW = 143
SQL_DYNAMIC_CURSOR_ATTRIBUTES1 = 144
SQL_DYNAMIC_CURSOR_ATTRIBUTES2 = 145
SQL_EXPRESSIONS_IN_ORDERBY = 27
SQL_FILE_USAGE = 84
SQL_FLOAT = 6
SQL_FORWARD_ONLY_CURSOR_ATTRIBUTES1 = 146
SQL_FORWARD_ONLY_CURSOR_ATTRIBUTES2 = 147
SQL_GETDATA_EXTENSIONS = 81
SQL_GROUP_BY = 88
SQL_GUID = -11
SQL_IDENTIFIER_CASE = 28
SQL_IDENTIFIER_QUOTE_CHAR = 29
SQL_INDEX_KEYWORDS = 148
SQL_INFO_SCHEMA_VIEWS = 149
SQL_INSERT_STATEMENT = 172
SQL_INTEGER = 4
SQL_INTEGRITY = 73
SQL_INTERVAL_DAY = 103
SQL_INTERVAL_DAY_TO_HOUR = 108
SQL_INTERVAL_DAY_TO_MINUTE = 109
SQL_INTERVAL_DAY_TO_SECOND = 110
SQL_INTERVAL_HOUR = 104
SQL_INTERVAL_HOUR_TO_MINUTE = 111
SQL_INTERVAL_HOUR_TO_SECOND = 112
SQL_INTERVAL_MINUTE = 105
SQL_INTERVAL_MINUTE_TO_SECOND = 113
SQL_INTERVAL_MONTH = 102
SQL_INTERVAL_SECOND = 106
SQL_INTERVAL_YEAR = 101
SQL_INTERVAL_YEAR_TO_MONTH = 107
SQL_KEYSET_CURSOR_ATTRIBUTES1 = 150
SQL_KEYSET_CURSOR_ATTRIBUTES2 = 151
SQL_KEYWORDS = 89
SQL_LIKE_ESCAPE_CLAUSE = 113
SQL_LOGIN_TIMEOUT = 103
SQL_LONGVARBINARY = -4
SQL_LONGVARCHAR = -1
SQL_MAX_ASYNC_CONCURRENT_STATEMENTS = 10022
SQL_MAX_BINARY_LITERAL_LEN = 112
SQL_MAX_CATALOG_NAME_LEN = 34
SQL_MAX_CHAR_LITERAL_LEN = 108
SQL_MAX_COLUMNS_IN_GROUP_BY = 97
SQL_MAX_COLUMNS_IN_INDEX = 98
SQL_MAX_COLUMNS_IN_ORDER_BY = 99
SQL_MAX_COLUMNS_IN_SELECT = 100
SQL_MAX_COLUMNS_IN_TABLE = 101
SQL_MAX_COLUMN_NAME_LEN = 30
SQL_MAX_CONCURRENT_ACTIVITIES = 1
SQL_MAX_CURSOR_NAME_LEN = 31
SQL_MAX_DRIVER_CONNECTIONS = 0
SQL_MAX_IDENTIFIER_LEN = 10005
SQL_MAX_INDEX_SIZE = 102
SQL_MAX_PROCEDURE_NAME_LEN = 33
SQL_MAX_ROW_SIZE = 104
SQL_MAX_ROW_SIZE_INCLUDES_LONG = 103
SQL_MAX_SCHEMA_NAME_LEN = 32
SQL_MAX_STATEMENT_LEN = 105
SQL_MAX_TABLES_IN_SELECT = 106
SQL_MAX_TABLE_NAME_LEN = 35
SQL_MAX_USER_NAME_LEN = 107
SQL_MULTIPLE_ACTIVE_TXN = 37
SQL_MULT_RESULT_SETS = 36
SQL_NEED_LONG_DATA_LEN = 111
SQL_NON_NULLABLE_COLUMNS = 75
SQL_NO_NULLS = 0
SQL_NULLABLE = 1
SQL_NULLABLE_UNKNOWN = 2
SQL_NULL_COLLATION = 85
SQL_NUMERIC = 2
SQL_NUMERIC_FUNCTIONS = 49
SQL_ODBC_CURSORS = 110
SQL_ODBC_INTERFACE_CONFORMANCE = 152
SQL_ODBC_VER = 10
SQL_OJ_ALL_COMPARISON_OPS = 64
SQL_OJ_CAPABILITIES = 115
SQL_OJ_FULL = 4
SQL_OJ_INNER = 32
SQL_OJ_LEFT = 1
SQL_OJ_NESTED = 8
SQL_OJ_NOT_ORDERED = 16
SQL_OJ_RIGHT = 2
SQL_OPT_TRACE = 104
SQL_OPT_TRACEFILE = 105
SQL_ORDER_BY_COLUMNS_IN_SELECT = 90
SQL_PACKET_SIZE = 112
SQL_PARAM_ARRAY_ROW_COUNTS = 153
SQL_PARAM_ARRAY_SELECTS = 154
SQL_PARAM_INPUT = 1
SQL_PARAM_INPUT_OUTPUT = 2
SQL_PARAM_OUTPUT = 4
SQL_PARAM_TYPE_UNKNOWN = 0
SQL_PC_NOT_PSEUDO = 1
SQL_PC_PSEUDO = 2
SQL_PC_UNKNOWN = 0
SQL_PROCEDURES = 21
SQL_PROCEDURE_TERM = 40
SQL_QUIET_MODE = 111
SQL_QUOTED_IDENTIFIER_CASE = 93
SQL_REAL = 7
SQL_RESULT_COL = 3
SQL_RETURN_VALUE = 5
SQL_ROW_UPDATES = 11
SQL_SCHEMA_TERM = 39
SQL_SCHEMA_USAGE = 91
SQL_SCOPE_CURROW = 0
SQL_SCOPE_SESSION = 2
SQL_SCOPE_TRANSACTION = 1
SQL_SCROLL_OPTIONS = 44
SQL_SEARCH_PATTERN_ESCAPE = 14
SQL_SERVER_NAME = 13
SQL_SMALLINT = 5
SQL_SPECIAL_CHARACTERS = 94
SQL_SQL92_DATETIME_FUNCTIONS = 155
SQL_SQL92_FOREIGN_KEY_DELETE_RULE = 156
SQL_SQL92_FOREIGN_KEY_UPDATE_RULE = 157
SQL_SQL92_GRANT = 158
SQL_SQL92_NUMERIC_VALUE_FUNCTIONS = 159
SQL_SQL92_PREDICATES = 160
SQL_SQL92_RELATIONAL_JOIN_OPERATORS = 161
SQL_SQL92_REVOKE = 162
SQL_SQL92_ROW_VALUE_CONSTRUCTOR = 163
SQL_SQL92_STRING_FUNCTIONS = 164
SQL_SQL92_VALUE_EXPRESSIONS = 165
SQL_SQL_CONFORMANCE = 118
SQL_SS_TIME2 = -154
SQL_SS_VARIANT = -150
SQL_SS_XML = -152
SQL_STANDARD_CLI_CONFORMANCE = 166
SQL_STATIC_CURSOR_ATTRIBUTES1 = 167
SQL_STATIC_CURSOR_ATTRIBUTES2 = 168
SQL_STRING_FUNCTIONS = 50
SQL_SUBQUERIES = 95
SQL_SYSTEM_FUNCTIONS = 51
SQL_TABLE_TERM = 45
SQL_TIMEDATE_ADD_INTERVALS = 109
SQL_TIMEDATE_DIFF_INTERVALS = 110
SQL_TIMEDATE_FUNCTIONS = 52
SQL_TINYINT = -6
SQL_TRANSLATE_DLL = 106
SQL_TRANSLATE_OPTION = 107
SQL_TXN_CAPABLE = 46
SQL_TXN_ISOLATION = 108
SQL_TXN_ISOLATION_OPTION = 72
SQL_TXN_READ_COMMITTED = 2
SQL_TXN_READ_UNCOMMITTED = 1
SQL_TXN_REPEATABLE_READ = 4
SQL_TXN_SERIALIZABLE = 8
SQL_TYPE_DATE = 91
SQL_TYPE_TIME = 92
SQL_TYPE_TIMESTAMP = 93
SQL_UNION = 96
SQL_UNKNOWN_TYPE = 0
SQL_USER_NAME = 47
SQL_VARBINARY = -3
SQL_VARCHAR = 12
SQL_WCHAR = -8
SQL_WLONGVARCHAR = -10
SQL_WMETADATA = -888
SQL_WVARCHAR = -9
SQL_XOPEN_CLI_YEAR = 10000


class Error(Exception):
    pass


class DatabaseError(Error):
    pass


class DataError(DatabaseError):
    pass


class OperationalError(DatabaseError):
    pass


class IntegrityError(DatabaseError):
    pass


class InternalError(DatabaseError):
    pass


class InterfaceError(DatabaseError):
    pass


class ProgrammingError(DatabaseError):
    pass


class NotSupportedError(DatabaseError):
    pass
