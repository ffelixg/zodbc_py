const std = @import("std");
const builtin = @import("builtin");
const py = @import("py");
const zodbc = @import("zodbc");
const utils = @import("utils.zig");
const FetchPy = @import("fetch_py.zig");
const put_py = @import("put_py.zig");
const fetch_py = FetchPy.fetch_py;
const FetchArrow = @import("fetch_arrow.zig");
const put_arrow = @import("put_arrow.zig");
const put_common = @import("put_common.zig");
const arrow = @import("arrow.zig");
const c = py.py;
const Obj = *c.PyObject;
pub const Connection = @import("Connection.zig");

const PyErr = py.PyErr;

const ConnectionCapsule = py.PyCapsule(Connection, "zodbc_con", Connection.deinit);

// TODO should probably rename to Cursor and cache descriptors
pub const Stmt = struct {
    stmt: zodbc.Statement,
    /// Keep a reference to the connection capsule so it isn't
    /// accidentally garbage collected before all its statements
    connection_capsule: Obj,
    /// Borrowed reference
    connection: *const Connection,
    dt7_fetch: utils.Dt7Fetch,
    rowcount: i64 = -1,

    result_set: ?struct {
        result_set: zodbc.ResultSet,
        stmt: *const Stmt,
        cache_column_names: ?std.ArrayListUnmanaged([:0]const u8) = null,
        cache_fetch_py_state: ?FetchPy = null,
        cache_fetch_arrow_state: ?FetchArrow = null,

        fn init(stmt: *const Stmt, allocator: std.mem.Allocator) !@This() {
            var thread_state = c.PyEval_SaveThread();
            defer if (thread_state) |t_state| c.PyEval_RestoreThread(t_state);
            const desc = try zodbc.Descriptor.AppRowDesc.fromStatement(stmt.stmt);
            const result_set = zodbc.ResultSet.init(
                stmt.stmt,
                desc,
                allocator,
            ) catch |err| switch (err) {
                error.NumResultColsError,
                error.NumResultColsSuccessWithInfo,
                error.NumResultColsInvalidHandle,
                => |err_i| return stmt.connection.odbcErrToPy(stmt.stmt, "NumResultCols", err_i, .{ .thread_state_ptr = &thread_state }),

                error.ColAttributeError,
                error.ColAttributeSuccessWithInfo,
                error.ColAttributeInvalidHandle,
                error.ColAttributeNoData,
                => |err_i| return utils.odbcErrToPy(stmt.stmt, "ColAttribute", err_i, .{ .thread_state_ptr = &thread_state }),

                error.BindColError,
                error.BindColSuccessWithInfo,
                error.BindColInvalidHandle,
                => |err_i| return utils.odbcErrToPy(stmt.stmt, "BindCol", err_i, .{ .thread_state_ptr = &thread_state }),

                error.SetStmtAttrError,
                error.SetStmtAttrSuccessWithInfo,
                error.SetStmtAttrInvalidHandle,
                => |err_i| return utils.odbcErrToPy(stmt.stmt, "SetStmtAttr", err_i, .{ .thread_state_ptr = &thread_state }),

                error.SetDescFieldError,
                error.SetDescFieldSuccessWithInfo,
                error.SetDescFieldInvalidHandle,
                error.OutOfMemory,
                => |err_i| return utils.odbcErrToPy(desc, "SetDescField", err_i, .{ .thread_state_ptr = &thread_state }),

                error.NoResultSet => return error.@"No results",
                inline else => |err_i| {
                    if (comptime std.mem.startsWith(u8, @errorName(err_i), "Unsupported SQL Type: ")) {
                        return err;
                    }
                    @compileError("Need to implement error handling for " ++ @errorName(err_i));
                },
            };
            return .{
                .result_set = result_set,
                .stmt = stmt,
            };
        }

        fn deinit(self: *@This()) !void {
            if (self.cache_column_names) |*names| {
                for (names.items) |name| {
                    self.stmt.connection.ally.free(name);
                }
                names.deinit(self.stmt.connection.ally);
            }
            if (self.cache_fetch_py_state) |fp| {
                fp.deinit(self.stmt.connection.ally);
            }
            if (self.cache_fetch_arrow_state) |fa| {
                fa.deinit(self.stmt.connection.ally);
            }
            try self.result_set.deinit();
        }

        pub fn columnNames(self: *@This()) ![][:0]const u8 {
            if (self.cache_column_names) |names| {
                return names.items;
            }

            const n_cols = self.result_set.n_cols;
            var names = try std.ArrayListUnmanaged([:0]const u8).initCapacity(
                self.stmt.connection.ally,
                n_cols,
            );
            errdefer names.deinit(self.stmt.connection.ally);
            errdefer for (names.items) |name| self.stmt.connection.ally.free(name);

            for (0..n_cols) |i_col| {
                const col_name = try self.result_set.stmt.colAttributeString(
                    @intCast(i_col + 1),
                    .name,
                    self.stmt.connection.ally,
                );
                errdefer self.stmt.connection.ally.free(col_name);
                names.appendAssumeCapacity(col_name);
            }
            self.cache_column_names = names;
            return names.items;
        }

        pub fn fetchPyState(self: *@This()) !FetchPy {
            if (self.cache_fetch_py_state) |fp| {
                return fp;
            }
            const fp = try FetchPy.init(
                &self.result_set,
                self.stmt.connection.ally,
                self.stmt.dt7_fetch,
            );
            self.cache_fetch_py_state = fp;
            return fp;
        }

        pub fn fetchArrowState(self: *@This()) !FetchArrow {
            // TODO error when switching between fetch py/arrow?
            if (self.cache_fetch_arrow_state) |fa| {
                return fa;
            }
            const fa = try FetchArrow.init(
                &self.result_set,
                self.stmt.connection.ally,
                self.stmt.dt7_fetch,
            );
            self.cache_fetch_arrow_state = fa;
            return fa;
        }
    } = null,

    fn deinit(self: *Stmt) callconv(.c) void {
        deinit_err(self) catch {};
    }

    fn deinit_err(self: *Stmt) !void {
        if (self.result_set) |*result_set| {
            try result_set.deinit();
            self.result_set = null;
        }
        try self.stmt.deinit();
        c.Py_DECREF(self.connection_capsule);
    }

    pub fn collectMessages(self: *const Stmt, messages: Obj, thread_state: *?*c.PyThreadState) !void {
        std.debug.assert(thread_state.* != null);
        c.PyEval_RestoreThread(thread_state.*);
        thread_state.* = null;
        defer thread_state.* = c.PyEval_SaveThread();

        const recs = zodbc.getDiagRecs(
            self.stmt,
            self.connection.ally,
        ) catch return;
        defer recs.deinit(self.connection.ally);
        for (recs.items) |rec| {
            const val1 = try std.fmt.allocPrint(
                self.connection.ally,
                "[{s}] ({})",
                .{ rec.sql_state, rec.native_error },
            );
            defer self.connection.ally.free(val1);
            const tuple = try py.zig_to_py(.{ val1, rec.message });
            defer c.Py_DECREF(tuple);
            if (py.py.PyList_Append(messages, tuple) != 0) {
                return PyErr;
            }
        }
    }
};
const StmtCapsule = py.PyCapsule(Stmt, "zodbc_stmt", Stmt.deinit);

pub fn connect(
    constr: []const u8,
    autocommit: bool,
    py_mod_globals: Connection.PyModGlobals,
) !Obj {
    const env = try zodbc.Environment.init(.v3_80);
    errdefer env.deinit() catch {};
    const con = try zodbc.Connection.init(env);
    errdefer con.deinit() catch {};
    // on by default
    if (!autocommit)
        try con.setConnectAttr(.{ .autocommit = .off });
    con.connectWithString(constr) catch |err| return utils.odbcErrToPy(con, "DriverConnect", err, .{});
    errdefer con.disconnect() catch {};

    const py_funcs = try Connection.PyFuncs.init();
    errdefer py_funcs.deinit();

    const dbg, const ally = if (builtin.mode == .Debug) blk: {
        const dbg = std.heap.c_allocator.create(Connection.DebugAllocator) catch unreachable;
        dbg.* = .init;
        dbg.backing_allocator = std.heap.c_allocator;
        break :blk .{ dbg, dbg.allocator() };
    } else .{ void{}, std.heap.c_allocator };

    return try ConnectionCapsule.create_capsule(Connection{
        .env = env,
        .con = con,
        .py_funcs = py_funcs,
        .dbg_allocator = dbg,
        .ally = ally,
        .py_mod_globals = py_mod_globals,
    });
}

pub fn setAutocommit(con: Obj, autocommit: bool) !void {
    const connection = try ConnectionCapsule.read_capsule(con);
    try connection.con.setConnectAttr(.{ .autocommit = if (autocommit) .on else .off });
}

pub fn getAutocommit(con: Obj) !bool {
    const connection = try ConnectionCapsule.read_capsule(con);
    var odbc_buf: [1024]u8 = undefined;
    odbc_buf = std.mem.zeroes(@TypeOf(odbc_buf));
    const autocommit = try connection.con.getConnectAttr(
        connection.ally,
        .autocommit,
        odbc_buf[0..],
    );
    return switch (autocommit.autocommit) {
        .on => true,
        .off => false,
    };
}

pub fn setTimeout(con: Obj, connection_timeout: u32) !void {
    const connection = try ConnectionCapsule.read_capsule(con);
    try connection.con.setConnectAttr(.{ .connection_timeout = connection_timeout });
}

pub fn getTimeout(con: Obj) !u32 {
    const connection = try ConnectionCapsule.read_capsule(con);
    var odbc_buf: [1024]u8 = undefined;
    odbc_buf = std.mem.zeroes(@TypeOf(odbc_buf));
    const connection_timeout = try connection.con.getConnectAttr(
        connection.ally,
        .connection_timeout,
        odbc_buf[0..],
    );
    return connection_timeout.connection_timeout;
}

pub fn cursor(con: Obj, datetime2_7_fetch: utils.Dt7Fetch) !Obj {
    const connection = try ConnectionCapsule.read_capsule(con);
    const stmt = try zodbc.Statement.init(connection.con);
    errdefer stmt.deinit() catch {};
    return try StmtCapsule.create_capsule(.{
        .stmt = stmt,
        .connection_capsule = c.Py_NewRef(con),
        .connection = connection,
        .dt7_fetch = datetime2_7_fetch,
    });
}

pub fn execute(cur_obj: Obj, query: []const u8, py_params: Obj, messages: Obj) !void {
    const cur = try StmtCapsule.read_capsule(cur_obj);

    if (cur.result_set) |*result_set| {
        try result_set.deinit();
        // try cur.stmt.closeCursor();
        cur.result_set = null;
    }

    var prepared = false;
    var params = put_py.toParams(
        cur.stmt,
        py_params,
        cur.connection.ally,
        cur.connection.py_funcs,
        &prepared,
        query,
    ) catch |err| switch (err) {
        error.CannotConvertPythonParameterDataType => {
            c.PyErr_SetString(
                cur.connection.py_mod_globals.errors.ProgrammingError,
                "Invalid parameter type.",
            );
            return PyErr;
        },
        else => return err,
    };
    defer put_common.deinitParams(&params, cur.connection.ally);

    var thread_state = c.PyEval_SaveThread();
    defer if (thread_state) |t_state| c.PyEval_RestoreThread(t_state);

    // Fixes issue with multiple execute calls without fetches but can error.
    // Maybe better to discard individual result sets?
    cur.stmt.closeCursor() catch {};

    const apd = zodbc.Descriptor.AppParamDesc.fromStatement(cur.stmt) catch |err|
        return cur.connection.odbcErrToPy(cur.stmt, "GetStmtAttr", err, .{ .thread_state_ptr = &thread_state });
    const ipd = zodbc.Descriptor.ImpParamDesc.fromStatement(cur.stmt) catch |err|
        return cur.connection.odbcErrToPy(cur.stmt, "GetStmtAttr", err, .{ .thread_state_ptr = &thread_state });
    try put_common.bindList(
        cur,
        ipd,
        apd,
        params,
        &thread_state,
    );
    errdefer if (params.items.len > 0) cur.stmt.free(.reset_params) catch {};

    var need_data: bool = false;
    if (prepared) {
        cur.stmt.execute() catch |err| switch (err) {
            error.ExecuteNoData => {},
            error.ExecuteNeedData => need_data = true,
            error.ExecuteSuccessWithInfo => try cur.collectMessages(messages, &thread_state),
            else => return cur.connection.odbcErrToPy(cur.stmt, "Execute", err, .{ .thread_state_ptr = &thread_state }),
        };
    } else {
        cur.stmt.execDirect(query) catch |err| switch (err) {
            error.ExecDirectNoData => {},
            error.ExecDirectNeedData => need_data = true,
            error.ExecDirectSuccessWithInfo => try cur.collectMessages(messages, &thread_state),
            else => return cur.connection.odbcErrToPy(cur.stmt, "ExecDirect", err, .{ .thread_state_ptr = &thread_state }),
        };
    }

    if (need_data) {
        try put_arrow.feedParams(
            cur.stmt,
            false,
            void{},
            params,
            cur.connection.ally,
            &thread_state,
        );
    }

    try put_common.checkTooManyParams(cur.stmt, params.items.len, &thread_state);

    cur.rowcount = cur.stmt.rowCount() catch |err|
        return utils.odbcErrToPy(cur.stmt, "RowCount", err, .{ .thread_state_ptr = &thread_state });

    if (params.items.len > 0) cur.stmt.free(.reset_params) catch |err|
        return utils.odbcErrToPy(cur.stmt, "FreeStmt", err, .{ .thread_state_ptr = &thread_state });
}

pub fn fetchtuples(cur_obj: Obj, n_rows: ?usize, native_uuid: bool) !Obj {
    const cur = try StmtCapsule.read_capsule(cur_obj);
    if (cur.result_set == null) {
        cur.result_set = try .init(cur, cur.connection.ally);
    }
    return fetch_py(
        &try cur.result_set.?.fetchPyState(),
        &cur.result_set.?.result_set,
        cur.connection.ally,
        n_rows,
        &cur.connection.py_funcs,
        .tuple,
        void{},
        native_uuid,
    );
}

pub fn fetchdicts(cur_obj: Obj, n_rows: ?usize, native_uuid: bool) !Obj {
    const cur = try StmtCapsule.read_capsule(cur_obj);
    if (cur.result_set == null) {
        cur.result_set = try .init(cur, cur.connection.ally);
    }

    const names = try cur.result_set.?.columnNames();
    for (names[0 .. names.len - 1], 0..) |name, i_name| {
        for (names[i_name + 1 ..], 0..) |name2, i_name2| {
            if (std.mem.eql(u8, name, name2)) {
                return py.raise(
                    .ValueError,
                    "Column name '{s}' appears twice at positions {} and {}",
                    .{ name, i_name, i_name2 },
                );
            }
        }
    }

    return fetch_py(
        &try cur.result_set.?.fetchPyState(),
        &cur.result_set.?.result_set,
        cur.connection.ally,
        n_rows,
        &cur.connection.py_funcs,
        .dict,
        names,
        native_uuid,
    );
}

pub fn skip(cur_obj: Obj, n_rows: usize) !void {
    const cur = try StmtCapsule.read_capsule(cur_obj);
    if (cur.result_set == null) {
        cur.result_set = try .init(cur, cur.connection.ally);
    }
    for (0..n_rows) |_| {
        if (try cur.result_set.?.result_set.borrowRow() == null) {
            return;
        }
    }
}

fn info_to_py_string(tag: zodbc.odbc.info.InfoTypeString, connection: *const Connection) !Obj {
    const info = connection.con.getInfoString(
        connection.ally,
        tag,
    ) catch |err| return utils.odbcErrToPy(connection.con, "GetInfo", err, .{});
    defer connection.ally.free(info);
    // ld.so assertion trips in debug mode without inlining, maybe zig bug? TODO try again in 0.16
    return @call(.always_inline, py.zig_to_py, .{info});
}

fn info_to_py_other(tag: zodbc.odbc.info.InfoType, connection: *const Connection, enum_as_int: bool) !Obj {
    switch (tag) {
        inline else => |tag_comp| {
            const info = connection.con.getInfoComptime(
                tag_comp,
            ) catch |err| return utils.odbcErrToPy(connection.con, "GetInfo", err, .{});
            if (@typeInfo(@TypeOf(info)) == .@"enum") {
                if (enum_as_int) {
                    return py.zig_to_py(@intFromEnum(info));
                } else {
                    return py.zig_to_py(@tagName(info));
                }
            } else {
                return py.zig_to_py(info);
            }
        },
    }
}

pub fn getinfo_named(con: Obj, info_name: []const u8) !Obj {
    const connection = try ConnectionCapsule.read_capsule(con);
    if (std.meta.stringToEnum(zodbc.odbc.info.InfoTypeString, info_name)) |tag| {
        return try info_to_py_string(tag, connection);
    }
    if (std.meta.stringToEnum(zodbc.odbc.info.InfoType, info_name)) |tag| {
        return try info_to_py_other(tag, connection, false);
    }

    const msg = comptime blk: {
        const fields = @typeInfo(zodbc.odbc.info.InfoTypeString).@"enum".fields ++ @typeInfo(zodbc.odbc.info.InfoType).@"enum".fields;
        var len = 0;
        for (fields) |field| {
            len += field.name.len + 2; // 2 for the quotes
        }
        len -= 2; // remove the last comma
        var opts: [len]u8 = undefined;
        var ix = 0;
        for (fields, 0..) |field, i_field| {
            @memcpy(opts[ix..].ptr, field.name);
            ix += field.name.len;
            if (i_field < fields.len - 1) {
                @memcpy(opts[ix..].ptr, ", ");
                ix += 2;
            }
        }
        std.debug.assert(ix == opts.len);
        break :blk "Unknown option {s}. Available: " ++ opts;
    };
    return py.raise(.ValueError, msg, .{info_name});
}

pub fn getinfo(con: Obj, info_int: u16) !Obj {
    const connection = try ConnectionCapsule.read_capsule(con);
    if (std.enums.fromInt(zodbc.odbc.info.InfoType, info_int)) |tag| {
        return try info_to_py_other(tag, connection, true);
    } else if (std.enums.fromInt(zodbc.odbc.info.InfoTypeString, info_int)) |tag| {
        return try info_to_py_string(tag, connection);
    } else {
        return py.raise(.ValueError, "Unknown GetInfo Enum: {d}", .{info_int});
    }
}

pub fn commit(con: Obj) !void {
    const connection = try ConnectionCapsule.read_capsule(con);
    const thread_state = c.PyEval_SaveThread();
    defer c.PyEval_RestoreThread(thread_state);
    try connection.con.endTran(.commit);
}

pub fn rollback(con: Obj) !void {
    const connection = try ConnectionCapsule.read_capsule(con);
    const thread_state = c.PyEval_SaveThread();
    defer c.PyEval_RestoreThread(thread_state);
    try connection.con.endTran(.rollback);
}

pub fn nextset(cur_obj: Obj) !bool {
    const cur = try StmtCapsule.read_capsule(cur_obj);
    if (cur.result_set) |*result_set| {
        try result_set.deinit();
        cur.result_set = null;
    }
    var thread_state = c.PyEval_SaveThread();
    defer if (thread_state) |t_state| c.PyEval_RestoreThread(t_state);
    cur.stmt.moreResults() catch |err| switch (err) {
        error.MoreResultsNoData => return false,
        else => return cur.connection.odbcErrToPy(cur.stmt, "MoreResults", err, .{ .thread_state_ptr = &thread_state }),
    };
    cur.rowcount = cur.stmt.rowCount() catch |err|
        return cur.connection.odbcErrToPy(cur.stmt, "RowCount", err, .{ .thread_state_ptr = &thread_state });

    return true;
}

pub fn con_close(con: Obj) !void {
    const connection = try ConnectionCapsule.read_capsule(con);
    if (connection.closed) return;
    connection.closed = true;
    const err1 = connection.con.endTran(.rollback);
    const err2 = connection.con.disconnect();
    err1 catch |err| return utils.odbcErrToPy(connection.con, "EndTran", err, .{});
    err2 catch |err| return utils.odbcErrToPy(connection.con, "Disconnect", err, .{});
}

pub fn con_closed(con: Obj) !bool {
    const connection = try ConnectionCapsule.read_capsule(con);
    return connection.closed;
}

pub fn cur_deinit(cur: Obj) !void {
    const stmt = try StmtCapsule.read_capsule(cur);
    try stmt.deinit_err();
}

pub fn rowcount(cur_obj: Obj) !i64 {
    const cur = try StmtCapsule.read_capsule(cur_obj);
    return cur.rowcount;
}

pub fn cancel(cur_obj: Obj) !void {
    var thread_state = c.PyEval_SaveThread();
    defer if (thread_state) |t_state| c.PyEval_RestoreThread(t_state);
    const cur = try StmtCapsule.read_capsule(cur_obj);
    cur.stmt.cancel() catch |err| switch (err) {
        error.CancelSuccessWithInfo => {}, // happens sometimes with sql server and no info is provided
        else => return utils.odbcErrToPy(cur.stmt, "Cancel", err, .{ .thread_state_ptr = &thread_state }),
    };
}

pub fn arrow_batch(cur_obj: Obj, n_rows: usize) !struct { Obj, Obj } {
    const cur = try StmtCapsule.read_capsule(cur_obj);
    if (cur.result_set == null) {
        cur.result_set = try .init(cur, arrow.ally);
    }

    const fetch_arrow = try cur.result_set.?.fetchArrowState();

    const schema, const array = try fetch_arrow.fetch_batch(
        &cur.result_set.?.result_set,
        arrow.ally,
        n_rows,
    );

    return .{
        try arrow.SchemaCapsule.create_capsule(schema),
        try arrow.ArrayCapsule.create_capsule(array),
    };
}

pub fn executemany_arrow(
    cur_obj: Obj,
    query: []const u8,
    schema_caps: Obj,
    array_caps: Obj,
    messages: Obj,
) !void {
    const schema_batch = try arrow.SchemaCapsule.read_capsule(schema_caps);
    const array_batch = try arrow.ArrayCapsule.read_capsule(array_caps);

    const cur = try StmtCapsule.read_capsule(cur_obj);
    if (cur.result_set) |*result_set| {
        try result_set.deinit();
        cur.result_set = null;
    }
    var thread_state = c.PyEval_SaveThread();
    defer if (thread_state) |t_state| c.PyEval_RestoreThread(t_state);
    // Fixes issue with multiple execute calls without fetches but can error.
    // Maybe better to discard individual result sets?
    cur.stmt.closeCursor() catch {};

    errdefer cur.stmt.free(.reset_params) catch {};
    put_arrow.executeMany(
        cur,
        query,
        schema_batch,
        array_batch,
        cur.connection.ally,
        &thread_state,
        messages,
    ) catch |err| switch (err) {
        error.PyErr => return PyErr,
        error.OutOfMemory => return utils.pyOutOfMemory(),
    };
    cur.stmt.free(.reset_params) catch |err|
        return utils.odbcErrToPy(cur.stmt, "FreeStmt", err, .{ .thread_state_ptr = &thread_state });
}

pub fn close_cursor(cur_obj: Obj) !void {
    const cur = try StmtCapsule.read_capsule(cur_obj);
    if (cur.result_set) |*result_set| {
        try result_set.deinit();
        cur.result_set = null;
    }
    cur.stmt.closeCursor() catch |err|
        return utils.odbcErrToPy(cur.stmt, "CloseCursor", err, .{});
}

pub fn column_names(cur_obj: Obj) !?[][:0]const u8 {
    const cur = try StmtCapsule.read_capsule(cur_obj);
    const RST = @typeInfo(@FieldType(Stmt, "result_set")).optional.child;
    if (cur.result_set == null) {
        cur.result_set = RST.init(cur, cur.connection.ally) catch |err| switch (err) {
            error.@"No results" => return null,
            else => return err,
        };
    }
    return try cur.result_set.?.columnNames();
}

pub fn drivers(ally: std.mem.Allocator) ![][]const u8 {
    const env = try zodbc.Environment.init(.v3_80);
    defer env.deinit() catch {};
    var list = try std.ArrayListUnmanaged([]const u8).initCapacity(ally, 5);

    var buf: [4096]u16 = undefined;
    var direction: u8 = zodbc.c.SQL_FETCH_FIRST;
    var n_fetched: i16 = 0;
    while (true) {
        // TODO put this in zodbc
        switch (zodbc.c.SQLDriversW(
            env.handle().?,
            direction,
            &buf,
            @intCast(buf.len),
            &n_fetched,
            null,
            0,
            null,
        )) {
            zodbc.c.SQL_SUCCESS, zodbc.c.SQL_SUCCESS_WITH_INFO => {},
            zodbc.c.SQL_NO_DATA => break,
            else => return error.@"SQLDriversW error",
        }
        direction = zodbc.c.SQL_FETCH_NEXT;
        try list.append(
            ally,
            try std.unicode.wtf16LeToWtf8Alloc(ally, buf[0..@intCast(n_fetched)]),
        );
    }
    return list.items;
}

pub fn dataSources(ally: std.mem.Allocator) !struct { keys: [][]const u8, vals: [][]const u8 } {
    const env = try zodbc.Environment.init(.v3_80);
    defer env.deinit() catch {};
    var keys = try std.ArrayListUnmanaged([]const u8).initCapacity(ally, 5);
    var vals = try std.ArrayListUnmanaged([]const u8).initCapacity(ally, 5);

    var buf_key: [4096]u16 = undefined;
    var buf_val: [4096]u16 = undefined;
    var n_fetched_key: i16 = 0;
    var n_fetched_val: i16 = 0;
    var direction: u8 = zodbc.c.SQL_FETCH_FIRST;
    while (true) {
        // TODO put this in zodbc
        switch (zodbc.c.SQLDataSourcesW(
            env.handle().?,
            direction,
            &buf_key,
            @intCast(buf_key.len),
            &n_fetched_key,
            &buf_val,
            @intCast(buf_val.len),
            &n_fetched_val,
        )) {
            zodbc.c.SQL_SUCCESS, zodbc.c.SQL_SUCCESS_WITH_INFO => {},
            zodbc.c.SQL_NO_DATA => break,
            else => return error.@"SQLDataSourcesW error",
        }
        direction = zodbc.c.SQL_FETCH_NEXT;
        try keys.append(
            ally,
            try std.unicode.wtf16LeToWtf8Alloc(ally, buf_key[0..@intCast(n_fetched_key)]),
        );
        try vals.append(
            ally,
            try std.unicode.wtf16LeToWtf8Alloc(ally, buf_val[0..@intCast(n_fetched_val)]),
        );
    }
    return .{ .keys = keys.items, .vals = vals.items };
}

pub fn getNoScan(cur_obj: Obj) !bool {
    const cur = try StmtCapsule.read_capsule(cur_obj);
    return switch (try cur.stmt.getStmtAttr(.noscan)) {
        .on => true,
        .off => false,
    };
}

pub fn setNoScan(cur_obj: Obj, noscan: bool) !void {
    const cur = try StmtCapsule.read_capsule(cur_obj);
    try cur.stmt.setStmtAttr(.noscan, if (noscan) .on else .off);
}
