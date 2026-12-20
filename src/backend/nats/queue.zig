//! Intrusive FIFOs. Callers choose the lifetime and synchronization boundary.
const Config = @import("../config.zig").NatsConfig;

pub const Budget = struct {
    messages: usize = 0,
    bytes: usize = 0,

    pub fn allows(self: Budget, cfg: Config, bytes: usize) bool {
        return self.messages < cfg.max_pending_messages and bytes <= cfg.max_pending_bytes - self.bytes;
    }

    pub fn add(self: *Budget, bytes: usize) void {
        self.messages += 1;
        self.bytes += bytes;
    }

    pub fn remove(self: *Budget, bytes: usize) void {
        self.messages -= 1;
        self.bytes -= bytes;
    }
};

pub fn Fifo(comptime T: type) type {
    return struct {
        first: ?*T = null,
        last: ?*T = null,

        pub fn push(self: *@This(), item: *T) void {
            item.next = null;
            if (self.last) |tail| tail.next = item else self.first = item;
            self.last = item;
        }

        pub fn pop(self: *@This()) ?*T {
            const item = self.first orelse return null;
            self.first = item.next;
            if (self.first == null) self.last = null;
            item.next = null;
            return item;
        }
    };
}
