const std = @import("std");
const py = @import("py");
const c = @import("c");
const Obj = *c.PyObject;
const zodbc = @import("zodbc");
const PyErr = py.PyErr;

pub inline fn pyCall(func: Obj, args: anytype) !Obj {
    // without limited api, PyObject_Vectorcall would give better performance
    const py_args = try @call(
        .always_inline,
        py.zig_to_py,
        .{args},
    );
    defer c.Py_DECREF(py_args);
    return c.PyObject_Call(
        func,
        py_args,
        null,
    ) orelse return py.PyErr;
}

pub inline fn attrsToStruct(comptime T: type, obj: Obj) !T {
    var result: T = undefined;

    inline for (@typeInfo(T).@"struct".fields) |field| {
        const py_value = c.PyObject_GetAttrString(obj, field.name) orelse return py.PyErr;
        defer c.Py_DECREF(py_value);

        const value = try py.py_to_zig(field.type, py_value, null);
        @field(result, field.name) = value;
    }

    return result;
}

pub fn pyOutOfMemory() error{PyErr} {
    _ = c.PyErr_NoMemory();
    return PyErr;
}

pub fn odbcErrToPy(
    has_handle: anytype,
    comptime name: []const u8,
    err: anytype,
    opt: struct {
        thread_state_ptr: ?*?*c.PyThreadState = null,
        env_con: ?*const @import("_zodbc.zig").EnvCon = null,
    },
) error{PyErr} {
    if (opt.thread_state_ptr) |thread_state| {
        if (thread_state.*) |ts| {
            c.PyEval_RestoreThread(ts);
            thread_state.* = null;
        }
    }

    switch (err) {
        inline else => |e| {
            const err_name = @errorName(e);
            if (comptime std.mem.eql(u8, err_name, "OutOfMemory")) {
                _ = c.PyErr_NoMemory();
                return PyErr;
            }
            if (comptime std.mem.eql(u8, err_name, "InvalidWtf8")) {
                return py.raise(.ValueError, "Encoding error while calling {s}\n", .{name});
            }
            if (comptime std.mem.eql(u8, err_name[0..name.len], name)) {
                const suffix = err_name[name.len..];
                if (comptime (std.mem.eql(u8, suffix, "Error") or std.mem.eql(u8, suffix, "SuccessWithInfo"))) {
                    const recs = zodbc.getDiagRecs(
                        has_handle,
                        std.heap.c_allocator,
                    ) catch {
                        return py.raise(.Exception, "Failed to get odbc diagnostics for {s}", .{name});
                    };
                    defer recs.deinit(std.heap.c_allocator);
                    if (recs.items.len == 0) {
                        return py.raise(.Exception, "Driver indicated {s} for {s} but did not provide diagnostic information", .{ suffix, name });
                    }
                    const rec = recs.items[0];
                    const message = std.fmt.allocPrintSentinel(
                        std.heap.c_allocator,
                        "[{s}]{s} (native: {}, caused by: {s})",
                        .{ rec.sql_state, rec.message, rec.native_error, err_name },
                        0,
                    ) catch |err_inner| switch (err_inner) {
                        error.OutOfMemory => {
                            _ = c.PyErr_NoMemory();
                            return PyErr;
                        },
                    };
                    defer std.heap.c_allocator.free(message);
                    if (opt.env_con) |env_con| {
                        const excs = env_con.py_mod_globals.errors;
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
                                py.py.PyErr_SetString(
                                    state_exc_pair[1],
                                    message.ptr,
                                );
                                return PyErr;
                            }
                        }
                    }
                    return py.raise(.Exception, "{s}: {s}", .{ err_name, message });
                } else if (comptime std.mem.eql(u8, suffix, "InvalidHandle")) {
                    return py.raise(.Exception, "Tried to call {s} with an invalid handle. Maybe the connection was closed?", .{name});
                }
                return py.raise(.Exception, "Encountered {s} while calling {s}\n", .{ suffix, name });
            }
            @compileError("Need to implement error handling for " ++ err_name);
        },
    }
}

pub const Dt7Fetch = enum(u4) { micro = 1, string = 2, nano = 3 };

pub fn ensurePrepared(
    stmt: zodbc.Statement,
    prepared: *bool,
    query: []const u8,
    thread_state: ?*?*c.PyThreadState,
) !void {
    if (prepared.*) return;
    stmt.prepare(query) catch |err| return odbcErrToPy(stmt, "Prepare", err, .{ .thread_state_ptr = thread_state });
    prepared.* = true;
}

pub fn raise(
    exc: anytype,
    comptime msg: []const u8,
    args: anytype,
    thread_state_ptr: ?*?*c.PyThreadState,
) error{PyErr} {
    if (thread_state_ptr) |thread_state| {
        if (thread_state.*) |ts| {
            c.PyEval_RestoreThread(ts);
            thread_state.* = null;
        }
    }

    if (@TypeOf(exc) == Obj) {
        const msg_formatted = std.fmt.allocPrintSentinel(
            std.heap.c_allocator,
            msg,
            args,
            0,
        ) catch |err| switch (err) {
            error.OutOfMemory => return pyOutOfMemory(),
        };
        defer std.heap.c_allocator.free(msg_formatted);
        c.PyErr_SetString(exc, msg_formatted);
        return PyErr;
    } else {
        return py.raise(exc, msg, args);
    }
}
