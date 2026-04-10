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
const ResultSet = @import("ResultSet.zig");

// TODO should probably cache descriptors
stmt: zodbc.Statement,
/// Keep a reference to the connection capsule so it isn't
/// accidentally garbage collected before all its statements
connection_capsule: Obj,
/// Borrowed reference
connection: *const Connection,
dt7_fetch: utils.Dt7Fetch,
rowcount: i64 = -1,

result_set: ?ResultSet = null,
driver_indicated_no_next_set: bool = false,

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

pub fn odbcErrToPy(
    self: *const @This(),
    comptime name: []const u8,
    err: anytype,
    thread_state_ptr: ?*?*c.PyThreadState,
) error{PyErr} {
    return self.connection.odbcErrToPyGeneral(self.stmt, name, err, thread_state_ptr);
}
