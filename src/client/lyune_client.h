#ifndef LYUNE_CLIENT_H
#define LYUNE_CLIENT_H
#include <stdint.h>
#include <stddef.h>
#ifdef __cplusplus
extern "C" {
#endif
/* One owning thread per client. All inputs are borrowed for the call.
 * A non-NULL error is a static UTF-8 error name; never free it. */
typedef struct lyune_client lyune_client;
enum lyune_destination { LYUNE_GATEWAY = 0, LYUNE_SERVICE, LYUNE_PEER, LYUNE_MULTICAST };
enum lyune_response_mode { LYUNE_REQUIRED = 0, LYUNE_NONE };
enum lyune_control_type {
    LYUNE_HEARTBEAT = 0x00,
    LYUNE_HEARTBEAT_ACK = 0x01,
    LYUNE_PING = 0x02,
    LYUNE_PONG = 0x03,
    LYUNE_AUTH_REQUEST = 0x10,
    LYUNE_AUTH_SUCCESS = 0x11,
    LYUNE_AUTH_FAILURE = 0x12,
    LYUNE_KICK_OFF = 0x20,
    LYUNE_DISCONNECT = 0x21,
    LYUNE_FORCE_CLOSE = 0x22,
    LYUNE_REDIRECT = 0x23,
    LYUNE_BIND_CHANNEL = 0x24,
    LYUNE_UNBIND_CHANNEL = 0x25,
    LYUNE_GATEWAY_ERROR = 0xf0
};
enum lyune_event_kind {
    LYUNE_RESPONSE = 1, LYUNE_PUSH, LYUNE_REJECTED, LYUNE_RESET,
    LYUNE_WSS_WRITE, LYUNE_ACCEPTED, LYUNE_EPHEMERAL,
    LYUNE_CHUNK, LYUNE_STREAM_END, LYUNE_STOPPED, LYUNE_PUSH_CHUNK,
    LYUNE_PUSH_END, LYUNE_OVERFLOW
};
typedef struct {
    uint64_t stream_id, dest_id, error_code;
    const uint8_t *data;
    size_t len;
    uint32_t kind, ttl_seconds;
    uint8_t dest, group, route_key;
} lyune_event;

uint32_t lyune_client_abi_version(void);
const char *lyune_client_raw(const char *ipv4, uint16_t port, const char *server_name,
                             const char *ca_pem_path, lyune_client **out);
/* Call only after the host has verified TLS and negotiated subprotocol lyune.v2. */
const char *lyune_client_wss(lyune_client **out);
void lyune_client_destroy(lyune_client *client);
/* Nonblocking. Drain queued events even if this reports a terminal error. */
const char *lyune_client_poll(lyune_client *client, uint8_t *ready);
const char *lyune_client_request(lyune_client *client, uint8_t dest, uint8_t group,
                                 uint8_t key, uint8_t mode, const uint8_t *body,
                                 size_t len, uint64_t *id);
/* Send a client-initiated gateway control. The core chooses the response
 * mode. AUTH_SUCCESS events contain dest_id, ttl_seconds and opaque data. */
const char *lyune_client_control(lyune_client *client, uint8_t control,
                                 const uint8_t *body, size_t len, uint64_t *id);
/* Incremental service calls. A nonzero final must be 1. A CHUNK event is
 * non-final. STREAM_END includes the final (possibly empty) payload after
 * transport FIN. ACCEPTED and REJECTED retain their one-shot meanings.
 * STOPPED ends upload only. RESET or OVERFLOW terminates the exchange.
 * Each body fits in one frame (0..65535 bytes). */
const char *lyune_client_open_stream(lyune_client *client, uint8_t group,
                                     uint8_t key, uint8_t mode, uint8_t final,
                                     const uint8_t *first, size_t len, uint64_t *id);
const char *lyune_client_write_stream(lyune_client *client, uint64_t id, uint8_t final,
                                      const uint8_t *body, size_t len);
/* Affects future pushes only. In incremental mode, consume PUSH_CHUNK and
 * PUSH_END on the same stream_id. The target prefix has already been removed. */
const char *lyune_client_stream_pushes(lyune_client *client, uint8_t enabled);

/* Binding calls return a request ID. Wait for RESPONSE before sending.
 * EPHEMERAL retains the encoded datagram. The decoded payload borrows data. */
const char *lyune_client_bind_channel(lyune_client *client, uint8_t channel,
                                      uint64_t group_id, uint64_t *id);
const char *lyune_client_unbind_channel(lyune_client *client, uint8_t channel, uint64_t *id);
const char *lyune_client_send_datagram(lyune_client *client, uint8_t channel,
                                       const uint8_t *body, size_t len);
const char *lyune_client_decode_datagram(const uint8_t *data, size_t len, uint8_t *channel,
                                         const uint8_t **payload, size_t *payload_len);
/* A failed WSS cancellation leaves the exchange intact. Drain pending writes
 * before retrying EventQueueFull. No partial RESET/STOP pair is emitted. */
const char *lyune_client_cancel(lyune_client *client, uint64_t id);
const char *lyune_client_feed_wss(lyune_client *client, const uint8_t *message, size_t len);
/* peek returns 1 on success. Data is borrowed until pop or destroy. */
uint8_t lyune_client_peek(lyune_client *client, lyune_event *out);
void lyune_client_pop(lyune_client *client);
#ifdef __cplusplus
}
#endif
#endif
