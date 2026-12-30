/* Compile as a standalone host against the installed header and shared library.
 * This checks C layout, pointer ownership and calls independently of Node-API. */
#include <lyune_client.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define CHECK(expr) do { \
    if (!(expr)) { \
        fprintf(stderr, "C client check failed at line %d: %s\n", __LINE__, #expr); \
        exit(EXIT_FAILURE); \
    } \
} while (0)

static lyune_event peek(lyune_client *client, uint32_t kind) {
    lyune_event event = {0};
    CHECK(lyune_client_peek(client, &event) == 1 && event.kind == kind);
    return event;
}

static void check_stream(lyune_client *client) {
    uint64_t id, binding;
    uint8_t first[] = {0x41, 0, 0x42};
    CHECK(lyune_client_control(client, LYUNE_AUTH_SUCCESS, NULL, 0, &id) != NULL);
    CHECK(lyune_client_open_stream(client, 1, 2, LYUNE_REQUIRED, 0, first, sizeof first, &id) == NULL);
    lyune_event open = peek(client, LYUNE_WSS_WRITE);
    CHECK(open.stream_id == id && open.len >= sizeof first);
    CHECK(lyune_client_write_stream(client, id, 2, NULL, 0) != NULL);
    CHECK(lyune_client_write_stream(client, id, 1, NULL, 0) == NULL);
    /* A second write must not invalidate the borrowed head or reuse the input. */
    first[0] = 0;
    CHECK(memcmp(open.data + open.len - sizeof first, "A\0B", sizeof first) == 0);
    lyune_client_pop(client);
    CHECK(peek(client, LYUNE_WSS_WRITE).stream_id == id);
    lyune_client_pop(client);
    CHECK(lyune_client_cancel(client, id) == NULL);
    CHECK(peek(client, LYUNE_WSS_WRITE).stream_id == id);
    lyune_client_pop(client);
    CHECK(lyune_client_bind_channel(client, 6, UINT64_MAX, &binding) == NULL && binding != id);
    CHECK(peek(client, LYUNE_WSS_WRITE).stream_id == binding);
    lyune_client_pop(client);
    CHECK(lyune_client_unbind_channel(client, 6, &id) == NULL && id != binding);
    CHECK(peek(client, LYUNE_WSS_WRITE).stream_id == id);
    lyune_client_pop(client);
}

static void check_cancel_retry(lyune_client *client) {
    uint64_t id;
    uint8_t ready = 0;
    CHECK(lyune_client_open_stream(client, 1, 2, LYUNE_REQUIRED, 0, NULL, 0, &id) == NULL);
    for (int i = 1; i < 127; ++i)
        CHECK(lyune_client_write_stream(client, id, 0, NULL, 0) == NULL);
    const char *err = lyune_client_cancel(client, id);
    CHECK(err && strcmp(err, "EventQueueFull") == 0);
    CHECK(lyune_client_poll(client, &ready) == NULL && ready);
    lyune_client_pop(client);
    CHECK(lyune_client_cancel(client, id) == NULL);
    for (int i = 0; i < 128; ++i) {
        CHECK(peek(client, LYUNE_WSS_WRITE).stream_id == id);
        lyune_client_pop(client);
    }
}

static void check_datagram(lyune_client *client) {
    const uint8_t body[] = {0, 0x7f, 0xff};
    const uint8_t *payload = NULL;
    size_t len = 0;
    uint8_t channel = 0;
    /* Loop the full WSS record back through the host boundary. */
    CHECK(lyune_client_send_datagram(client, 6, body, sizeof body) == NULL);
    lyune_event wire = peek(client, LYUNE_WSS_WRITE);
    CHECK(lyune_client_feed_wss(client, wire.data, wire.len) == NULL);
    lyune_client_pop(client);
    lyune_event event = peek(client, LYUNE_EPHEMERAL);
    CHECK(lyune_client_decode_datagram(event.data, event.len, &channel, &payload, &len) == NULL);
    CHECK(channel == 6 && len == sizeof body && memcmp(body, payload, len) == 0);
    lyune_client_pop(client);
}

int main(void) {
    uint8_t ready = 0;
    lyune_client *client = NULL;
    CHECK(lyune_client_abi_version() == 1);
    CHECK(lyune_client_wss(&client) == NULL && client != NULL);
    CHECK(lyune_client_poll(client, &ready) == NULL && ready);
    CHECK(lyune_client_stream_pushes(client, 1) == NULL);
    check_stream(client);
    check_cancel_retry(client);
    check_datagram(client);
    lyune_event unused;
    CHECK(lyune_client_peek(client, &unused) == 0);
    lyune_client_destroy(client);
    puts("C client ABI checks passed");
    return EXIT_SUCCESS;
}
