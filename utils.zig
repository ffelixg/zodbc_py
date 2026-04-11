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

pub const Dt7Fetch = enum(u4) { micro = 1, string = 2, nano = 3 };

pub fn ensurePrepared(
    cursor: @import("Cursor.zig"),
    prepared: *bool,
    query: []const u8,
    thread_state: ?*?*c.PyThreadState,
) !void {
    if (prepared.*) return;
    cursor.stmt.prepare(query) catch |err| return cursor.odbcErrToPy("Prepare", err, .{ .thread_state_ptr = thread_state });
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
