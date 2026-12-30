//! Parameters for one picoquic endpoint and its UDP socket. Each listener
//! and outbound client receives its own immutable value.
const settings = @import("../foundation/mod.zig").config.transport;
const quic_c = @import("c.zig");

pub const Config = struct {
    /// A zero port lets the OS choose an ephemeral port for an outbound client.
    bind_address: [4]u8 = .{ 0, 0, 0, 0 },
    bind_port: u16 = 0,
    max_connections: u32 = 256,
    idle_timeout_ms: u64 = 30_000,
    alpn: [:0]const u8 = settings.default_alpn,
    congestion_algorithm: settings.CongestionControl = .bbr,

    /// Local identity, presented by a listener or a client using mutual TLS.
    cert_file: ?[:0]const u8 = null,
    key_file: ?[:0]const u8 = null,
    root_cert_file: ?[:0]const u8 = null,
    verify_cert: bool = true,
    /// Only peer listeners require a client certificate.
    require_client_auth: bool = false,

    initial_max_data: u64 = 10_000_000,
    initial_max_stream_data_bidi_local: u64 = 1_000_000,
    initial_max_stream_data_bidi_remote: u64 = 1_000_000,
    initial_max_streams_bidi: u64 = 128,
    /// The application protocol only accepts bidirectional streams.
    initial_max_streams_uni: u64 = 0,
    /// Raw clients and their listener opt in. Direct and peer links use streams.
    max_datagram_frame_size: u16 = 0,

    pub fn getCongestionAlgorithm(self: *const Config) *quic_c.c.picoquic_congestion_algorithm_t {
        return switch (self.congestion_algorithm) {
            .reno => quic_c.c.picoquic_newreno_algorithm,
            .cubic => quic_c.c.picoquic_cubic_algorithm,
            .bbr => quic_c.c.picoquic_bbr_algorithm,
            .fast => quic_c.c.picoquic_fastcc_algorithm,
        };
    }
};
