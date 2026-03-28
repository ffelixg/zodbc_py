const std = @import("std");
const py = @import("py");
const c = @import("c");
const zodbc = @import("zodbc");
const utils = @import("utils.zig");
const Obj = *c.PyObject;
const Connection = @import("Connection.zig");
const FetchPy = @import("fetch_py.zig");
const FetchArrow = @import("fetch_arrow.zig");
const Cursor = @This();

// TODO should probably cache descriptors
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
    cursor: *const Cursor,
    cache_column_names: ?std.ArrayListUnmanaged([:0]const u8) = null,
    cache_fetch_py_state: ?FetchPy = null,
    cache_fetch_arrow_state: ?FetchArrow = null,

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
            error.ColAttributeNoData,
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
                self.cursor.connection.ally.free(name);
            }
            names.deinit(self.cursor.connection.ally);
        }
        if (self.cache_fetch_py_state) |fp| {
            fp.deinit(self.cursor.connection.ally);
        }
        if (self.cache_fetch_arrow_state) |fa| {
            fa.deinit(self.cursor.connection.ally);
        }
        try self.result_set.deinit();
    }

    pub fn columnNames(self: *@This()) ![][:0]const u8 {
        if (self.cache_column_names) |names| {
            return names.items;
        }

        const n_cols = self.result_set.n_cols;
        var names = try std.ArrayListUnmanaged([:0]const u8).initCapacity(
            self.cursor.connection.ally,
            n_cols,
        );
        errdefer names.deinit(self.cursor.connection.ally);
        errdefer for (names.items) |name| self.cursor.connection.ally.free(name);

        for (0..n_cols) |i_col| {
            const col_name = try self.result_set.stmt.colAttributeString(
                @intCast(i_col + 1),
                .name,
                self.cursor.connection.ally,
            );
            errdefer self.cursor.connection.ally.free(col_name);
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
} = null,

pub fn deinit(self: *Cursor) callconv(.c) void {
    deinit_err(self) catch {};
}

pub fn deinit_err(self: *Cursor) !void {
    if (self.result_set) |*result_set| {
        try result_set.deinit();
        self.result_set = null;
    }
    try self.stmt.deinit();
    c.Py_DECREF(self.connection_capsule);
}

pub fn collectMessages(self: *const Cursor, messages: Obj, thread_state: *?*c.PyThreadState) !void {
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
            return py.PyErr;
        }
    }
}
