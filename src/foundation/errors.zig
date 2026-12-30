//! Errors raised inside callbacks cannot propagate through the C event loop.
//! A thread-local handler can capture them without intercepting other workers.
const std = @import("std");

pub const Source = enum { transport, session };
pub const ErrorContext = struct {
    source: Source,
    message: []const u8,
    raw_error: anyerror,
};

const Handler = *const fn (ErrorContext) void;
threadlocal var handler: ?Handler = null;

pub fn setHandler(new_handler: ?Handler) void {
    handler = new_handler;
}

pub fn reportError(source: Source, message: []const u8, err: anyerror) void {
    if (handler) |capture| return capture(.{ .source = source, .message = message, .raw_error = err });
    std.log.err("[{s}] {s}: {}", .{ @tagName(source), message, err });
}
