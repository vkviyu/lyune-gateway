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
enum lyune_event_kind {
    LYUNE_RESPONSE = 1, LYUNE_PUSH, LYUNE_REJECTED, LYUNE_RESET,
    LYUNE_WSS_WRITE, LYUNE_ACCEPTED, LYUNE_EPHEMERAL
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
const char *lyune_client_cancel(lyune_client *client, uint64_t id);
const char *lyune_client_feed_wss(lyune_client *client, const uint8_t *message, size_t len);
/* peek returns 1 on success. Data is borrowed until pop or destroy. */
uint8_t lyune_client_peek(lyune_client *client, lyune_event *out);
void lyune_client_pop(lyune_client *client);
#ifdef __cplusplus
}
#endif
#endif
