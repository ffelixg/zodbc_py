const std = @import("std");
const py = @import("py");

pub const ArrowSchema = extern struct {
    // Array type description
    format: [*:0]const u8,
    name: ?[*:0]const u8,
    metadata: ?[*]const u8 = null,
    flags: i64 = 0,
    n_children: i64 = 0,
    children: ?[*]*ArrowSchema = null,
    dictionary: ?[*]ArrowSchema = null,

    // Release callback
    release: ?*const fn (*ArrowSchema) callconv(.c) void,
    // Opaque producer-specific data
    private_data: ?*anyopaque,
};

pub const ArrowArray = extern struct {
    // Array data description
    length: i64,
    null_count: i64,
    offset: i64 = 0,
    n_buffers: i64,
    n_children: i64 = 0,
    buffers: [*]?[*]u8,
    children: ?[*]*ArrowArray = null,
    dictionary: ?[*]ArrowArray = null,

    // Release callback
    release: ?*const fn (*ArrowArray) callconv(.c) void,
    // Opaque producer-specific data, must be pointer sized
    private_data: ?*anyopaque,
};

pub const SchemaCapsule = py.PyCapsule(ArrowSchema, "arrow_schema", &struct {
    fn deinit(self: *ArrowSchema) callconv(.c) void {
        if (self.release) |release|
            release(self);
    }
}.deinit);

pub const ArrayCapsule = py.PyCapsule(ArrowArray, "arrow_array", &struct {
    fn deinit(self: *ArrowArray) callconv(.c) void {
        if (self.release) |release|
            release(self);
    }
}.deinit);
