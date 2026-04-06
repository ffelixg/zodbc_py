const std = @import("std");
const c = @import("c");
const py = @import("py");
const zodbc = @import("zodbc");
const utils = @import("utils.zig");
const FetchPy = @import("fetch_py.zig");
const FetchArrow = @import("fetch_arrow.zig");
const Cursor = @import("Cursor.zig");
const Obj = *c.PyObject;

result_set: zodbc.ResultSet,
cursor: *const Cursor,
cache_column_names: ?std.ArrayListUnmanaged(Obj) = null,
cache_fetch_py_state: ?FetchPy = null,
cache_fetch_arrow_state: ?FetchArrow = null,
cache_description: ?Obj = null,

pub fn init(cursor: *const Cursor, allocator: std.mem.Allocator) !@This() {
    var thread_state = c.PyEval_SaveThread();
    defer if (thread_state) |t_state| c.PyEval_RestoreThread(t_state);
    const desc = try zodbc.Descriptor.AppRowDesc.fromStatement(cursor.stmt);
    const result_set = zodbc.ResultSet.init(
        cursor.stmt,
        desc,
        allocator,
    ) catch |err| switch (err) {
        error.NumResultColsError,
        error.NumResultColsSuccessWithInfo,
        error.NumResultColsInvalidHandle,
        => |err_i| return cursor.connection.odbcErrToPy(cursor.stmt, "NumResultCols", err_i, .{ .thread_state_ptr = &thread_state }),

        error.ColAttributeError,
        error.ColAttributeSuccessWithInfo,
        error.ColAttributeInvalidHandle,
        => |err_i| return utils.odbcErrToPy(cursor.stmt, "ColAttribute", err_i, .{ .thread_state_ptr = &thread_state }),

        error.BindColError,
        error.BindColSuccessWithInfo,
        error.BindColInvalidHandle,
        => |err_i| return utils.odbcErrToPy(cursor.stmt, "BindCol", err_i, .{ .thread_state_ptr = &thread_state }),

        error.SetStmtAttrError,
        error.SetStmtAttrSuccessWithInfo,
        error.SetStmtAttrInvalidHandle,
        => |err_i| return utils.odbcErrToPy(cursor.stmt, "SetStmtAttr", err_i, .{ .thread_state_ptr = &thread_state }),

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
        .cursor = cursor,
    };
}

pub fn deinit(self: *@This()) !void {
    if (self.cache_column_names) |*names| {
        for (names.items) |name| {
            c.Py_DECREF(name);
        }
        names.deinit(self.cursor.connection.ally);
    }
    if (self.cache_description) |desc| {
        c.Py_DECREF(desc);
    }
    if (self.cache_fetch_py_state) |fp| {
        fp.deinit(self.cursor.connection.ally);
    }
    if (self.cache_fetch_arrow_state) |fa| {
        fa.deinit(self.cursor.connection.ally);
    }
    try self.result_set.deinit();
}

pub fn columnNames(self: *@This(), lowercase: bool) ![]Obj {
    if (self.cache_column_names) |names| {
        return names.items;
    }

    const n_cols = self.result_set.n_cols;
    var names = try std.ArrayListUnmanaged(Obj).initCapacity(
        self.cursor.connection.ally,
        n_cols,
    );
    errdefer names.deinit(self.cursor.connection.ally);
    errdefer for (names.items) |name| c.Py_DECREF(name);

    for (0..n_cols) |i_col| {
        const col_name = try self.result_set.stmt.colAttributeString(
            @intCast(i_col + 1),
            .name,
            self.cursor.connection.ally,
        );
        defer self.cursor.connection.ally.free(col_name);

        const py_col_name = try py.zig_to_py(col_name);
        defer c.Py_DECREF(py_col_name);

        const maybe_lower = if (lowercase)
            c.PyObject_CallMethod(py_col_name, "lower", "") orelse return error.PyErr
        else
            c.Py_NewRef(py_col_name);
        defer c.Py_DECREF(maybe_lower);

        names.appendAssumeCapacity(c.Py_NewRef(maybe_lower));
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
        self.cursor.connection.ally,
        self.cursor.dt7_fetch,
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
        self.cursor.connection.ally,
        self.cursor.dt7_fetch,
    );
    self.cache_fetch_arrow_state = fa;
    return fa;
}

pub fn description(self: *@This(), lowercase: bool) !Obj {
    if (self.cache_description) |desc| {
        return c.Py_NewRef(desc);
    }
    // TODO maybe reuse data from ResultSet init
    const Entry = struct { Obj, Obj, ?u8, i64, i64, i64, bool };
    const entries = try self.cursor.connection.ally.alloc(
        Entry,
        self.result_set.n_cols,
    );
    defer self.cursor.connection.ally.free(entries);
    const column_names = try self.columnNames(lowercase);
    for (self.result_set.columns.items, 0.., entries) |col, i_col, *entry| {
        const constructors = self.cursor.connection.py_mod_globals.class_constructors;

        const type_code = switch (col.c_type) {
            .binary => constructors.bytes,
            .bit => constructors.bool,
            .char, .wchar => constructors.str,
            .date, .type_date => constructors.date,
            .time, .type_time, .ss_time2 => constructors.time,
            .timestamp, .type_timestamp, .ss_timestampoffset => constructors.datetime,
            .double => constructors.float,
            .guid => constructors.uuid,
            .tinyint, .short, .long => constructors.int,
            .utinyint, .ushort, .ulong, .ubigint => constructors.int,
            .stinyint, .sshort, .slong, .sbigint => constructors.int,
            .numeric => constructors.decimal,
            else => return error.@"Encountered unmapped type when constructing description",
        };

        entry.* = .{
            column_names[i_col],
            type_code,
            null,
            try self.cursor.stmt.colAttribute(@intCast(i_col + 1), .length),
            try self.cursor.stmt.colAttribute(@intCast(i_col + 1), .precision),
            try self.cursor.stmt.colAttribute(@intCast(i_col + 1), .scale),
            switch (try self.cursor.stmt.colAttribute(@intCast(i_col + 1), .nullable)) {
                .nullable => true,
                .no_nulls => false,
                .nullable_unknown => true,
            },
        };
    }

    // reference stolen by zig_to_py
    for (entries) |entry| {
        c.Py_INCREF(entry.@"0");
        c.Py_INCREF(entry.@"1");
    }
    self.cache_description = try py.zig_to_py(entries);
    return c.Py_NewRef(self.cache_description.?);
}
