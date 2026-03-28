const std = @import("std");
const c = @import("c");
const zodbc = @import("zodbc");
const utils = @import("utils.zig");
const FetchPy = @import("fetch_py.zig");
const FetchArrow = @import("fetch_arrow.zig");
const Cursor = @import("Cursor.zig");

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
