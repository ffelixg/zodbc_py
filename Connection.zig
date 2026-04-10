const std = @import("std");
const c = @import("c");
const zodbc = @import("zodbc");
const builtin = @import("builtin");
const utils = @import("utils.zig");

const Obj = *c.PyObject;

pub const DebugAllocator = std.heap.DebugAllocator(.{
    .never_unmap = true,
    .retain_metadata = true,
    .safety = true,
    .thread_safe = true,
});

/// Place to store objects that are managed by the python side but instanciated
/// or otherwise used by the zig extension
/// For reference counting, we rely on the global references inside zodbc.py
pub const PyModGlobals = struct {
    errors: struct {
        Error: Obj,
        DatabaseError: Obj,
        DataError: Obj,
        OperationalError: Obj,
        IntegrityError: Obj,
        InternalError: Obj,
        InterfaceError: Obj,
        ProgrammingError: Obj,
        NotSupportedError: Obj,
    },
    class_constructors: struct {
        datetime: Obj,
        date: Obj,
        time: Obj,
        timezone: Obj,
        timedelta: Obj,
        decimal: Obj,
        uuid: Obj,
        int: Obj,
        str: Obj,
        bytes: Obj,
        bool: Obj,
        float: Obj,
    },
    row_factory: Obj,
};

env: zodbc.Environment,
con: zodbc.Connection,
closed: bool = false,
dbg_allocator: if (builtin.mode == .Debug) *DebugAllocator else void,
ally: std.mem.Allocator,
py_mod_globals: PyModGlobals,

/// Only called via garbage collection
pub fn deinit(self: *@This()) callconv(.c) void {
    if (!self.closed) {
        self.con.endTran(.rollback) catch {};
        self.con.disconnect() catch {};
    }
    // TODO maybe use python warnings?
    self.con.deinit() catch {};
    self.env.deinit() catch {};
    if (builtin.mode == .Debug) {
        if (self.dbg_allocator.deinit() != .ok) @panic("Memory issue");
        std.heap.c_allocator.destroy(self.dbg_allocator);
    }
}

pub fn programmingError(self: *const @This(), comptime message: []const u8) error{PyErr} {
    return utils.raise(
        self.py_mod_globals.errors.ProgrammingError,
        message,
        .{},
        null,
    );
}

pub fn odbcErrToPyGeneral(
    self: *const @This(),
    has_handle: anytype,
    comptime name: []const u8,
    err: anytype,
    thread_state_ptr: ?*?*c.PyThreadState,
) error{PyErr} {
    if (thread_state_ptr) |thread_state| {
        if (thread_state.*) |ts| {
            c.PyEval_RestoreThread(ts);
            thread_state.* = null;
        }
    }

    const excs = self.py_mod_globals.errors;
    switch (err) {
        inline else => |e| {
            const err_name = @errorName(e);
            if (comptime std.mem.eql(u8, err_name, "OutOfMemory"))
                return utils.pyOutOfMemory();
            if (comptime std.mem.eql(u8, err_name, "InvalidWtf8")) {
                return utils.raise(@as(Obj, c.PyExc_UnicodeEncodeError), "Encoding error while calling {s}\n", .{name}, null);
            }
            if (comptime std.mem.eql(u8, err_name[0..name.len], name)) {
                const suffix = err_name[name.len..];
                if (comptime (std.mem.eql(u8, suffix, "Error") or std.mem.eql(u8, suffix, "SuccessWithInfo"))) {
                    const recs = zodbc.getDiagRecs(
                        has_handle,
                        self.ally,
                    ) catch {
                        return utils.raise(excs.InternalError, "Failed to get odbc diagnostics for {s}", .{name}, null);
                    };
                    defer recs.deinit(self.ally);
                    if (recs.items.len == 0) {
                        return utils.raise(excs.InternalError, "Driver indicated {s} for {s} but did not provide diagnostic information", .{ suffix, name }, null);
                    }
                    const rec = recs.items[0];
                    var exc: Obj = excs.InternalError;
                    inline for (.{
                        .{ "01002", excs.OperationalError },
                        .{ "08001", excs.OperationalError },
                        .{ "08003", excs.OperationalError },
                        .{ "08004", excs.OperationalError },
                        .{ "08007", excs.OperationalError },
                        .{ "08S01", excs.OperationalError },
                        .{ "0A000", excs.NotSupportedError },
                        .{ "28000", excs.InterfaceError },
                        .{ "40002", excs.IntegrityError },
                        .{ "22", excs.DataError },
                        .{ "23", excs.IntegrityError },
                        .{ "24", excs.ProgrammingError },
                        .{ "25", excs.ProgrammingError },
                        .{ "42", excs.ProgrammingError },
                        .{ "HY001", excs.OperationalError },
                        .{ "HY014", excs.OperationalError },
                        .{ "HYT00", excs.OperationalError },
                        .{ "HYT01", excs.OperationalError },
                        .{ "IM001", excs.InterfaceError },
                        .{ "IM002", excs.InterfaceError },
                        .{ "IM003", excs.InterfaceError },
                    }) |state_exc_pair| {
                        if (std.mem.eql(u8, rec.sql_state[0..state_exc_pair[0].len], state_exc_pair[0])) {
                            exc = state_exc_pair[1];
                        }
                    }
                    return utils.raise(
                        exc,
                        "[{s}]{s} (native: {}, caused by: {s})",
                        .{ rec.sql_state, rec.message, rec.native_error, err_name },
                        null,
                    );
                } else if (comptime std.mem.eql(u8, suffix, "InvalidHandle")) {
                    return self.programmingError("Tried to use an invalid handle. Maybe the connection was closed?");
                }
                return utils.raise(excs.InternalError, "Encountered {s} while calling {s}\n", .{ suffix, name }, null);
            }
            @compileError("Need to implement error handling for " ++ err_name);
        },
    }
}

pub fn odbcErrToPy(
    self: *const @This(),
    comptime name: []const u8,
    err: anytype,
    thread_state_ptr: ?*?*c.PyThreadState,
) error{PyErr} {
    return self.odbcErrToPyGeneral(self.con, name, err, thread_state_ptr);
}
