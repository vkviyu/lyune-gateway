//! One send budget per turn, shared by both kinds of QUIC endpoint.
//! A picoquic batch belongs to one destination. Its length says nothing
//! about other ready connections on the same socket.

const std = @import("std");
const foundation = @import("../foundation/mod.zig");
const io = @import("../io/mod.zig");
const quic = @import("../quic/mod.zig");
const return_path = @import("return_path.zig");
const PacketInfo = quic.endpoint.PacketInfo;

pub const ReturnPath = struct {
    tracker: *return_path.Tracker,
    sender: io.forward.Sender,
    worker_id: u8,
};

const budget = 64;

pub const Pump = struct {
    buffer: [64 * 1024]u8 = undefined,
    batch: [budget]io.loop.Packet = undefined,

    pub fn drive(self: *Pump, endpoint: *quic.endpoint.Endpoint, udp: *io.loop.IoLoop, path: ?ReturnPath) void {
        self.drain(endpoint, udp, path);
        const next = endpoint.getNextWakeTime();
        const delay = (next -| quic.c.currentTime()) / std.time.us_per_ms;
        udp.updateTimer(std.math.clamp(delay, 1, 10_000));
    }

    fn drain(self: *Pump, endpoint: anytype, udp: anytype, path: ?ReturnPath) void {
        var work: usize = 0;
        while (work < budget and !udp.hasPendingSends()) {
            const packet = endpoint.preparePendingPacket(&self.buffer) orelse {
                // Processing a timeout, a closed connection or a pacing event
                // may yield no bytes while another connection is ready now.
                if (endpoint.getNextWakeTime() > quic.c.currentTime()) break;
                work += 1;
                continue;
            };
            // Never truncate the last GSO train to enforce the budget. Once
            // prepared, all its segments belong to us, including a short tail.
            work += 1 + (packet.data.len - 1) / packet.segment_size;
            self.transmit(udp, packet, path);
        }
    }

    fn transmit(self: *Pump, udp: anytype, packet: PacketInfo, path: ?ReturnPath) void {
        const peer = if (path) |p| p.tracker.lookupRoute(packet.dest, quic.c.currentTime()) else null;
        var offset: usize = 0;
        var count: usize = 0;
        while (offset < packet.data.len) {
            const end = @min(offset + packet.segment_size, packet.data.len);
            const data = packet.data[offset..end];
            offset = end;
            if (peer) |target| {
                // The ingress node expects individual datagrams, never a GSO train.
                const p = path.?;
                p.sender.sendResponse(target.node_id, target.worker_id, p.worker_id, data, packet.dest) catch |err| {
                    foundation.err.reportError(.transport, "L4 return tunnel send failed", err);
                };
                continue;
            }
            self.batch[count] = .{ .data = data, .dest = packet.dest };
            count += 1;
            if (count == self.batch.len or offset == packet.data.len) {
                udp.sendBatch(self.batch[0..count]) catch |err| {
                    foundation.err.reportError(.transport, "UDP send batch failed", err);
                };
                count = 0;
            }
        }
    }
};

const Probe = struct {
    queued: []const ?PacketInfo,
    polled: usize = 0,
    sent: usize = 0,
    bytes: usize = 0,
    last_port: u16 = 0,
    blocked: bool = false,

    fn hasPendingSends(self: *const Probe) bool {
        return self.blocked;
    }

    fn getNextWakeTime(self: *Probe) u64 {
        return if (self.polled < self.queued.len) 0 else std.math.maxInt(u64);
    }
    fn preparePendingPacket(self: *Probe, _: []u8) ?PacketInfo {
        if (self.polled == self.queued.len) return null;
        defer self.polled += 1;
        return self.queued[self.polled];
    }
    fn sendBatch(self: *Probe, packets: []const io.loop.Packet) !void {
        self.sent += packets.len;
        for (packets) |pkt| {
            self.bytes += pkt.data.len;
            self.last_port = pkt.dest.getPort();
        }
    }
};

test "one short train and an empty wake do not hide a second connection" {
    const queue = [_]?PacketInfo{
        .{ .data = "one", .dest = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 1), .segment_size = 3 },
        null,
        .{ .data = "two", .dest = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 2), .segment_size = 3 },
    };
    var probe = Probe{ .queued = &queue };
    var pump = Pump{};
    pump.drain(&probe, &probe, null);
    try std.testing.expectEqual(2, probe.sent);
    try std.testing.expectEqual(2, probe.last_port);
}

test "budget bounds empty wakes and preserves an entire final train" {
    const dest = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 1);
    var queue = [_]?PacketInfo{null} ** (budget + 2);
    queue[budget] = .{ .data = "X" ** 131, .dest = dest, .segment_size = 2 };
    queue[budget + 1] = .{ .data = "z", .dest = dest, .segment_size = 1 };
    var probe = Probe{ .queued = &queue };
    var pump = Pump{};
    pump.drain(&probe, &probe, null);
    try std.testing.expectEqual(budget, probe.polled);
    pump.drain(&probe, &probe, null);
    try std.testing.expectEqual(66, probe.sent);
    try std.testing.expectEqual(131, probe.bytes);
    pump.drain(&probe, &probe, null);
    try std.testing.expectEqual(67, probe.sent);
    try std.testing.expectEqual(132, probe.bytes);
}

test "socket backpressure leaves the next packet in picoquic" {
    const queue = [_]?PacketInfo{.{ .data = "wait", .dest = foundation.net.initIp4(.{ 127, 0, 0, 1 }, 1), .segment_size = 4 }};
    var probe = Probe{ .queued = &queue, .blocked = true };
    var pump = Pump{};
    pump.drain(&probe, &probe, null);
    try std.testing.expectEqual(0, probe.polled);
    probe.blocked = false;
    pump.drain(&probe, &probe, null);
    try std.testing.expectEqual(1, probe.sent);
}
