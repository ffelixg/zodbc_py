const std = @import("std");
const py = @import("py");
const zodbc = @import("zodbc");
const c = py.py;
const Obj = *c.PyObject;
const fmt = @import("fmt.zig");
const utils = @import("utils.zig");
const pyCall = utils.pyCall;
const Dt7Fetch = utils.Dt7Fetch;
const arrow = @import("arrow.zig");
const zeit = @import("zeit");

const CDataType = zodbc.odbc.types.CDataType;

const Conversions = enum {
    begin_row,
    end_row,

    wchar,
    sshort,
    ushort,
    slong,
    ulong,
    float,
    double,
    bit,
    stinyint,
    utinyint,
    sbigint,
    ubigint,
    binary,
    numeric,
    guid,
    type_date,
    type_time,
    type_timestamp__second,
    type_timestamp__milli,
    type_timestamp__micro,
    type_timestamp__nano,
    type_timestamp__string,
    ss_timestampoffset__second,
    ss_timestampoffset__milli,
    ss_timestampoffset__micro,
    ss_timestampoffset__nano,
    ss_timestampoffset__string,
    ss_time2__second,
    ss_time2__milli,
    ss_time2__micro,
    ss_time2__nano,

    fn ArrowType(tag: Conversions) type {
        return switch (tag) {
            .wchar => u64,
            .sshort => tag.Type(),
            .ushort => tag.Type(),
            .slong => tag.Type(),
            .ulong => tag.Type(),
            .float => tag.Type(),
            .double => tag.Type(),
            .bit => std.DynamicBitSetUnmanaged.MaskInt,
            .stinyint => tag.Type(),
            .utinyint => tag.Type(),
            .sbigint => tag.Type(),
            .ubigint => tag.Type(),
            .binary => u64,
            .numeric => i128,
            .guid => u32,
            .type_date => i32,
            .type_time => i32,
            .type_timestamp__second => i64,
            .type_timestamp__milli => i64,
            .type_timestamp__micro => i64,
            .type_timestamp__nano => i64,
            .type_timestamp__string => u32,
            .ss_timestampoffset__second => i64,
            .ss_timestampoffset__milli => i64,
            .ss_timestampoffset__nano => i64,
            .ss_timestampoffset__micro => i64,
            .ss_timestampoffset__string => u32,
            .ss_time2__second => i32,
            .ss_time2__milli => i32,
            .ss_time2__micro => i64,
            .ss_time2__nano => i64,
            .begin_row, .end_row => unreachable,
        };
    }

    fn isVarArrow(tag: Conversions) bool {
        return switch (tag) {
            .wchar, .binary, .ss_timestampoffset__string, .type_timestamp__string, .guid => true,
            else => false,
        };
    }

    fn asTypeValue(comptime tag: Conversions, data: []u8) Type(tag) {
        return std.mem.bytesToValue(Type(tag), data);
    }

    fn Type(comptime tag: Conversions) type {
        @setEvalBranchQuota(0xFFFF_FFFF);
        if (tag == .begin_row or tag == .end_row) {
            return void;
        }
        var tok = std.mem.tokenizeSequence(u8, @tagName(tag), "__");
        return std.enums.nameCast(zodbc.odbc.types.CDataType, tok.next().?).Type();
    }
};

const Schema = struct {
    name: [:0]const u8,
    format: []const u8,
    nullable: bool,

    fn deinit(self: @This(), allocator: std.mem.Allocator) void {
        allocator.free(self.name);
        allocator.free(self.format);
    }
};

fn bitSetLen(n_rows: usize) usize {
    return std.math.divCeil(usize, n_rows, @bitSizeOf(std.DynamicBitSetUnmanaged.MaskInt)) catch unreachable;
}

const Array = struct {
    data: ?[]u8,
    value: []u8,
    valid_mem: []std.DynamicBitSetUnmanaged.MaskInt,
    tag: Conversions,

    inline fn valid(self: *@This(), n_rows_max: usize) std.DynamicBitSetUnmanaged {
        return .{ .bit_length = n_rows_max, .masks = self.valid_mem.ptr };
    }

    fn init(n_rows: usize, tag: Conversions, arena: *std.heap.ArenaAllocator) !@This() {
        const allocator = arena.allocator();
        const valid_mem = try allocator.alignedAlloc(std.DynamicBitSetUnmanaged.MaskInt, .of(u128), bitSetLen(n_rows));
        errdefer allocator.free(valid_mem);
        @memset(valid_mem, 0);

        switch (tag) {
            .begin_row, .end_row => unreachable,
            inline else => |comp_tag| {
                const T = comp_tag.ArrowType();
                if (comptime comp_tag.isVarArrow()) {
                    comptime std.debug.assert(T == u64 or T == u32);
                    const value = try allocator.alignedAlloc(T, .of(u128), n_rows + 1);
                    errdefer allocator.free(value);
                    value[0] = 0;
                    const data = try allocator.alignedAlloc(u8, .of(u128), n_rows * 42);
                    errdefer allocator.free(data);
                    return .{
                        .data = data,
                        .value = @ptrCast(value),
                        .valid_mem = valid_mem,
                        .tag = comp_tag,
                    };
                }
                if (comp_tag == .bit) {
                    comptime std.debug.assert(T == std.DynamicBitSetUnmanaged.MaskInt);
                    const bitset_mem = try allocator.alignedAlloc(T, .of(u128), bitSetLen(n_rows));
                    errdefer allocator.free(bitset_mem);
                    @memset(bitset_mem, 0);
                    return .{
                        .data = null,
                        .value = @ptrCast(bitset_mem),
                        .valid_mem = valid_mem,
                        .tag = comp_tag,
                    };
                }
                const value = try allocator.alignedAlloc(T, .of(u128), n_rows);
                errdefer allocator.free(value);
                return .{
                    .data = null,
                    .value = @ptrCast(value),
                    .valid_mem = valid_mem,
                    .tag = comp_tag,
                };
            },
        }
    }
};

cycle: []Conversions,
cols: []Schema,

pub fn init(res: *const zodbc.ResultSet, allocator: std.mem.Allocator, dt7_fetch: Dt7Fetch) !@This() {
    var cols: std.ArrayListUnmanaged(Schema) = try .initCapacity(allocator, res.n_cols);
    defer cols.deinit(allocator);
    defer for (cols.items) |col| col.deinit(allocator);

    const cycle = try allocator.alloc(Conversions, res.n_cols + 1);
    errdefer allocator.free(cycle);
    for (res.columns.items, 0..) |col, i_col| {
        cycle[i_col] = switch (col.c_type) {
            inline else => |c_type| blk_outer: {
                const tag: Conversions, const fmt_raw = switch (c_type) {
                    .wchar => .{ .wchar, "U" },
                    .sshort => .{ .sshort, "s" },
                    .ushort => .{ .ushort, "S" },
                    .slong => .{ .slong, "i" },
                    .ulong => .{ .ulong, "I" },
                    .float => .{ .float, "f" },
                    .double => .{ .double, "g" },
                    .bit => .{ .bit, "b" },
                    .stinyint => .{ .stinyint, "c" },
                    .utinyint => .{ .utinyint, "C" },
                    .sbigint => .{ .sbigint, "l" },
                    .ubigint => .{ .ubigint, "L" },
                    .binary => .{ .binary, "Z" },
                    .guid => .{ .guid, "u" },
                    .numeric => .{ .numeric, "d:{},{}" },
                    .type_date => .{ .type_date, "tdD" },
                    .type_time => .{ .type_time, "tts" },
                    .type_timestamp => blk: {
                        const prec = try res.stmt.colAttribute(@intCast(i_col + 1), .precision);
                        std.debug.assert(prec >= 0);
                        if (prec == 0) {
                            break :blk .{ .type_timestamp__second, "tss:" };
                        } else if (prec <= 3) {
                            break :blk .{ .type_timestamp__milli, "tsm:" };
                        } else if (prec <= 6) {
                            break :blk .{ .type_timestamp__micro, "tsu:" };
                        } else if (prec <= 9) {
                            switch (dt7_fetch) {
                                .micro => break :blk .{ .type_timestamp__micro, "tsu:" },
                                .nano => break :blk .{ .type_timestamp__nano, "tsn:" },
                                .string => break :blk .{ .type_timestamp__string, "u" },
                            }
                        } else {
                            unreachable;
                        }
                    },
                    .ss_timestampoffset => blk: {
                        const prec = try res.stmt.colAttribute(@intCast(i_col + 1), .precision);
                        std.debug.assert(prec >= 0);
                        if (prec == 0) {
                            break :blk .{ .ss_timestampoffset__second, "tss:+00:00" };
                        } else if (prec <= 3) {
                            break :blk .{ .ss_timestampoffset__milli, "tsm:+00:00" };
                        } else if (prec <= 6) {
                            break :blk .{ .ss_timestampoffset__micro, "tsu:+00:00" };
                        } else if (prec <= 9) {
                            switch (dt7_fetch) {
                                .micro => break :blk .{ .ss_timestampoffset__micro, "tsu:+00:00" },
                                .nano => break :blk .{ .ss_timestampoffset__nano, "tsn:+00:00" },
                                .string => break :blk .{ .ss_timestampoffset__string, "u" },
                            }
                        } else {
                            unreachable;
                        }
                    },
                    .ss_time2 => blk: {
                        const prec = try res.stmt.colAttribute(@intCast(i_col + 1), .precision);
                        std.debug.assert(prec >= 0);
                        if (prec == 0) {
                            break :blk .{ .ss_time2__second, "tts" };
                        } else if (prec <= 3) {
                            break :blk .{ .ss_time2__milli, "ttm" };
                        } else if (prec <= 6) {
                            break :blk .{ .ss_time2__micro, "ttu" };
                        } else if (prec <= 9) {
                            break :blk .{ .ss_time2__nano, "ttn" };
                        } else {
                            unreachable;
                        }
                    },
                    // .type_timestamp, .ss_timestampoffset, .ss_time2 => blk: {
                    //     const prec = try res.stmt.colAttribute(@intCast(i_col + 1), .precision);
                    //     std.debug.assert(prec >= 0);
                    //     const prefix, const suffix = switch (c_type) {
                    //         .ss_timestampoffset => .{ "ts", "+00:00" },
                    //         .type_timestamp => .{ "ts", "" },
                    //         .ss_time2 => .{ "tt", "" },
                    //         else => unreachable,
                    //     };
                    //     switch (prec) {
                    //         inline 0 => break :blk .{ std.meta.stringToEnum(Conversions, @tagName(c_type) ++ "_second"), prefix ++ "s" ++ suffix },
                    //         inline 7...9 => blk: {
                    //             if (c_type == .ss_time2) {
                    //                 break :blk .{ std.meta.stringToEnum(Conversions, @tagName(c_type) ++ "_nano"), prefix ++ "n" ++ suffix };
                    //             }
                    //             switch (dt7_fetch) {
                    //                 .micro => break :blk .{ std.meta.stringToEnum(Conversions, @tagName(c_type) ++ "_micro"), prefix ++ "u" ++ suffix },
                    //                 .nano => break :blk .{ std.meta.stringToEnum(Conversions, @tagName(c_type) ++ "_nano"), prefix ++ "n" ++ suffix },
                    //                 .string => break :blk .{ std.meta.stringToEnum(Conversions, @tagName(c_type) ++ "_string"), "u" },
                    //             }
                    //         },
                    //     }
                    else => return error.ConversionNotImplemented,
                };
                const format = switch (col.c_type) {
                    // TODO make fmt_raw comptime?
                    .numeric => try std.fmt.allocPrint(allocator, "d:{},{}", .{
                        try res.stmt.colAttribute(@intCast(i_col + 1), .precision),
                        try res.stmt.colAttribute(@intCast(i_col + 1), .scale),
                    }),
                    else => try allocator.dupe(u8, fmt_raw),
                };
                errdefer allocator.free(format);

                const name = try res.stmt.colAttributeString(@intCast(i_col + 1), .name, allocator);
                errdefer allocator.free(name);

                cols.appendAssumeCapacity(.{
                    .name = name,
                    .format = format,
                    .nullable = try res.stmt.colAttribute(@intCast(i_col + 1), .nullable) != .no_nulls,
                });
                break :blk_outer tag;
            },
        };
    }

    cycle[cycle.len - 1] = .end_row;
    return .{ .cycle = cycle, .cols = try cols.toOwnedSlice(allocator) };
}

pub fn deinit(self: *const @This(), allocator: std.mem.Allocator) void {
    for (self.cols) |col| {
        col.deinit(allocator);
    }
    allocator.free(self.cols);
    allocator.free(self.cycle);
}

fn createArena() !*std.heap.ArenaAllocator {
    var arena: std.heap.ArenaAllocator = .init(std.heap.c_allocator);
    const container = try arena.allocator().create(std.heap.ArenaAllocator);
    container.* = arena;
    return container;
}

pub fn fetch_batch(
    self: *const @This(),
    result_set: *@import("ResultSet.zig"),
    n_rows: usize,
) !struct { arrow.ArrowSchema, arrow.ArrowArray } {
    const res = &result_set.result_set;
    const ally = result_set.cursor.connection.ally;
    var thread_state = c.PyEval_SaveThread();
    defer if (thread_state) |ts| c.PyEval_RestoreThread(ts);
    _ = &thread_state;

    const arenas_arrays = try ally.alloc(*std.heap.ArenaAllocator, res.n_cols);
    defer ally.free(arenas_arrays);
    const arenas_schemas = try ally.alloc(*std.heap.ArenaAllocator, res.n_cols);
    defer ally.free(arenas_schemas);

    for (arenas_arrays, arenas_schemas) |*arr, *sch| {
        arr.* = try createArena();
        sch.* = try createArena();
    }
    const arena_batch_array = try createArena();
    const arena_batch_schema = try createArena();
    errdefer {
        for (arenas_arrays, arenas_schemas) |arr, sch| {
            arr.deinit();
            sch.deinit();
        }
        arena_batch_array.deinit();
        arena_batch_schema.deinit();
    }

    const arrays = try ally.alloc(Array, res.n_cols);
    defer ally.free(arrays);

    for (self.cycle[0..res.n_cols], arenas_arrays, arrays) |conv, arena, *arr| {
        arr.* = try .init(n_rows, conv, arena);
    }

    var i_col: usize = 0;
    var i_row: usize = 0;
    sw: switch (Conversions.begin_row) {
        .begin_row => {
            i_col = 0;
            if (i_row >= n_rows) {
                break :sw;
            }
            if (try res.borrowRow() == null)
                break :sw;
            std.debug.assert(i_col == 0);
            continue :sw self.cycle[0];
        },
        .end_row => {
            i_row += 1;
            continue :sw .begin_row;
        },
        inline else => |conv| {
            const arr = &arrays[i_col];
            const values: []conv.ArrowType() = @ptrCast(@alignCast(arr.value));
            if (res.borrowed_row[i_col]) |bytes| {
                var valid = arr.valid(n_rows);
                valid.set(i_row);
                if (comptime conv.isVarArrow()) {
                    try odbcToArrowVar(
                        conv,
                        i_row,
                        bytes,
                        values,
                        &arr.data.?,
                        arenas_arrays[i_col],
                    );
                } else if (comptime conv == .bit) {
                    var bitset: std.DynamicBitSetUnmanaged = .{ .bit_length = n_rows, .masks = values.ptr };
                    switch (conv.asTypeValue(bytes)) {
                        0 => bitset.unset(i_row),
                        1 => bitset.set(i_row),
                        else => unreachable,
                    }
                } else {
                    values[i_row] = try odbcToArrowScalar(bytes, conv);
                }
            } else {
                var valid = arr.valid(n_rows);
                valid.unset(i_row);
                if (conv.isVarArrow()) {
                    values[i_row + 1] = values[i_row];
                }
            }
            i_col += 1;
            continue :sw self.cycle[i_col];
        },
    }

    const batch_array_children = try arena_batch_array.allocator().alloc(
        *arrow.ArrowArray,
        res.n_cols,
    );
    const batch_array = arrow.ArrowArray{
        .length = @intCast(i_row),
        .null_count = 0,
        .n_buffers = 1,
        .buffers = (try arena_batch_array.allocator().dupe(?[*]u8, &.{null})).ptr,
        .n_children = @intCast(batch_array_children.len),
        .children = batch_array_children.ptr,
        .release = ReleaseArena(arrow.ArrowArray),
        .private_data = @ptrCast(arena_batch_array),
    };
    for (batch_array_children, arrays, arenas_arrays) |*arr_child, *arr, arena| {
        arr_child.* = try arena.allocator().create(arrow.ArrowArray);
        arr_child.*.* = .{
            .length = @intCast(i_row),
            .null_count = @intCast(i_row - arr.valid(i_row).count()),
            .n_buffers = if (arr.data != null) 3 else 2,
            .buffers = (try arena.allocator().dupe(?[*]u8, &.{
                @ptrCast(arr.valid_mem.ptr),
                arr.value.ptr,
                if (arr.data) |data| data.ptr else null,
            })).ptr,
            .release = ReleaseArena(arrow.ArrowArray),
            .private_data = @ptrCast(arena),
        };
    }

    const batch_schema_children = try arena_batch_schema.allocator().alloc(
        *arrow.ArrowSchema,
        res.n_cols,
    );
    const batch_schema = arrow.ArrowSchema{
        .format = "+s",
        .name = "",
        .n_children = @intCast(batch_schema_children.len),
        .children = batch_schema_children.ptr,
        .release = ReleaseArena(arrow.ArrowSchema),
        .private_data = @ptrCast(arena_batch_schema),
    };
    for (batch_schema_children, self.cols, arenas_schemas) |*sch_child, col, arena| {
        sch_child.* = try arena.allocator().create(arrow.ArrowSchema);
        sch_child.*.* = .{
            .name = (try arena.allocator().dupeZ(u8, col.name)).ptr,
            .format = (try arena.allocator().dupeZ(u8, col.format)).ptr,
            .flags = if (col.nullable) 2 else 0,
            .release = ReleaseArena(arrow.ArrowSchema),
            .private_data = @ptrCast(arena),
        };
    }

    return .{ batch_schema, batch_array };
}

inline fn odbcToArrowVar(
    comptime conv: Conversions,
    i_row: usize,
    bytes: []const u8,
    values: []conv.ArrowType(),
    data: *[]u8,
    arena: *std.heap.ArenaAllocator,
) !void {
    const min_available = switch (conv) {
        .binary, .wchar => (std.math.divCeil(usize, bytes.len * 2, 2) catch unreachable) * 3,
        .ss_timestampoffset__string, .type_timestamp__string => {
            @panic("TODO");
        },
        .guid => 36,
        else => @compileError(@tagName(conv) ++ " is not a variable length type"),
    };
    if (data.len - values[i_row] < min_available) {
        data.* = try arena.allocator().realloc(
            data.*,
            @max(@divFloor(data.len, 2) * 3, data.len + min_available),
        );
    }

    const bytes_T: []const conv.Type() = @ptrCast(@alignCast(bytes));
    switch (conv) {
        .binary => {
            @memcpy(data.*[values[i_row] .. values[i_row] + bytes_T.len], bytes_T);
            values[i_row + 1] = values[i_row] + @as(conv.ArrowType(), @intCast(bytes_T.len));
        },
        .wchar => {
            const len = std.unicode.wtf16LeToWtf8(data.*[values[i_row]..], bytes_T);
            values[i_row + 1] = values[i_row] + @as(conv.ArrowType(), @intCast(len));
        },
        .ss_timestampoffset__string, .type_timestamp__string => {
            @panic("TODO");
        },
        .guid => {
            std.debug.assert(bytes.len == 16);
            std.debug.assert(bytes_T.len == 1);
            const src = fmt.uuidToString(bytes_T[0]);
            @memcpy(data.*[values[i_row] .. values[i_row] + src.len], &src);
            values[i_row + 1] = values[i_row] + @as(conv.ArrowType(), @intCast(src.len));
        },
        else => @compileError(@tagName(conv) ++ " is not a variable length type"),
    }
}

inline fn odbcToArrowScalar(
    bytes: []u8,
    comptime conv: Conversions,
) !conv.ArrowType() {
    const val = conv.asTypeValue(bytes);

    switch (conv) {
        .sshort,
        .ushort,
        .slong,
        .ulong,
        .float,
        .double,
        .stinyint,
        .utinyint,
        .sbigint,
        .ubigint,
        => return val,
        .numeric => return @as(i128, @bitCast(val.val)) * switch (val.sign) {
            1 => @as(i2, 1),
            0 => @as(i2, -1),
            else => unreachable,
        },
        .type_date,
        .type_time,
        .type_timestamp__second,
        .type_timestamp__milli,
        .type_timestamp__micro,
        .type_timestamp__nano,
        .ss_timestampoffset__second,
        .ss_timestampoffset__milli,
        .ss_timestampoffset__micro,
        .ss_timestampoffset__nano,
        .ss_time2__second,
        .ss_time2__milli,
        .ss_time2__micro,
        .ss_time2__nano,
        => {
            const T = conv.Type();
            const prec_mult = comptime blk: {
                var tok = std.mem.tokenizeSequence(u8, @tagName(conv), "__");
                _ = tok.next().?;
                const prec_name = tok.next();
                if (prec_name) |n|
                    if (std.mem.eql(u8, n, "second"))
                        break :blk 9
                    else if (std.mem.eql(u8, n, "milli"))
                        break :blk 6
                    else if (std.mem.eql(u8, n, "micro"))
                        break :blk 3
                    else if (std.mem.eql(u8, n, "nano"))
                        break :blk 0
                    else
                        @compileError("Unknown precision name: " ++ n)
                else
                    break :blk null;
            };
            const A = conv.ArrowType();
            var arrow_val: A = 0;
            if (@hasField(T, "year")) {
                arrow_val += @intCast(zeit.daysFromCivil(.{
                    .year = @intCast(val.year),
                    .month = @enumFromInt(val.month),
                    .day = @intCast(val.day),
                }));
            }
            if (@hasField(T, "hour")) {
                arrow_val *= 24 * 3600;
                arrow_val += (0 +
                    @as(A, val.hour) * 3600 +
                    @as(A, val.minute) * 60 +
                    @as(A, val.second));
            }
            if (@hasField(T, "timezone_hour")) {
                arrow_val -= @as(A, val.timezone_hour) * 3600;
                arrow_val -= @as(A, val.timezone_minute) * 60;
            }
            if (@hasField(T, "fraction")) {
                const err = error.@"Datetime(7) value is too large or too small for Arrow type with nano second precision";
                arrow_val = std.math.mul(A, arrow_val, std.math.pow(A, 10, 9 - prec_mult)) catch return err;
                arrow_val = std.math.add(A, arrow_val, @divTrunc(
                    @as(A, @intCast(val.fraction)),
                    std.math.pow(A, 10, prec_mult),
                )) catch return err;
            }
            return arrow_val;
        },
        else => @compileError("Conversion " ++ @tagName(conv) ++ " is not a scalar type"),
    }
}

fn ReleaseArena(T: type) *const fn (*T) callconv(.c) void {
    return struct {
        fn release(self: *T) callconv(.c) void {
            std.debug.assert(self.release != null);
            self.release = null;
            if (self.children) |children| {
                for (children[0..@intCast(self.n_children)]) |child| {
                    child.release.?(child);
                }
            }
            const arena: *std.heap.ArenaAllocator = @ptrCast(@alignCast(self.private_data));
            arena.deinit();
        }
    }.release;
}
