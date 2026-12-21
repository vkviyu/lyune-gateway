/* Electron main / Node-API 8. All protocol and transport state belongs to Zig. */
#include <node_api.h>
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>
#include "lyune_client.h"

typedef struct { lyune_client *client; } Holder;
static const napi_type_tag client_tag = { 0xb18c74d091421e40ULL, 0xadcc71f0815a6659ULL };

static napi_value fail(napi_env env, const char *reason) {
    napi_throw_error(env, reason, reason);
    return NULL;
}
#define CHECK(call) do { if ((call) != napi_ok) return fail(env, #call); } while (0)
#define CORE(call) do { const char *error = (call); if (error) return fail(env, error); } while (0)

static void finalize(napi_env env, void *data, void *hint) {
    (void)env; (void)hint;
    Holder *h = data;
    lyune_client_destroy(h->client);
    free(h);
}

static napi_value wrap(napi_env env, lyune_client *client) {
    napi_value object;
    Holder *h = calloc(1, sizeof(*h));
    if (!h) {
        lyune_client_destroy(client);
        return fail(env, "OutOfMemory");
    }
    h->client = client;
    if (napi_create_object(env, &object) != napi_ok ||
        napi_type_tag_object(env, object, &client_tag) != napi_ok ||
        napi_wrap(env, object, h, finalize, NULL, NULL) != napi_ok) {
        finalize(env, h, NULL);
        return fail(env, "CannotWrapClient");
    }
    return object;
}

static bool args(napi_env env, napi_callback_info info, napi_value *argv, size_t count) {
    size_t argc = count;
    return napi_get_cb_info(env, info, &argc, argv, NULL, NULL) == napi_ok && argc == count;
}

static Holder *handle(napi_env env, napi_value object) {
    bool tagged = false;
    void *p = NULL;
    if (napi_check_object_type_tag(env, object, &client_tag, &tagged) != napi_ok || !tagged ||
        napi_unwrap(env, object, &p) != napi_ok) return NULL;
    return p;
}

static bool number(napi_env env, napi_value value, uint32_t max, uint32_t *out) {
    double n;
    if (napi_get_value_double(env, value, &n) != napi_ok || !(n >= 0 && n <= max)) return false;
    *out = (uint32_t)n;
    return n == *out;
}

static bool utf8(napi_env env, napi_value value, char *out, size_t size) {
    size_t len, copied;
    return napi_get_value_string_utf8(env, value, NULL, 0, &len) == napi_ok &&
        len > 0 && len < size &&
        napi_get_value_string_utf8(env, value, out, size, &copied) == napi_ok &&
        copied == len && !memchr(out, 0, len);
}

static napi_value raw(napi_env env, napi_callback_info info) {
    napi_value argv[4];
    char ip[16], sni[256], ca[4096];
    uint32_t port;
    if (!args(env, info, argv, 4) || !utf8(env, argv[0], ip, sizeof(ip)) ||
        !number(env, argv[1], 65535, &port) || !utf8(env, argv[2], sni, sizeof(sni)) ||
        !utf8(env, argv[3], ca, sizeof(ca))) return fail(env, "InvalidEndpoint");
    lyune_client *client;
    CORE(lyune_client_raw(ip, (uint16_t)port, sni, ca, &client));
    return wrap(env, client);
}

static napi_value wss(napi_env env, napi_callback_info info) {
    (void)info;
    lyune_client *client;
    CORE(lyune_client_wss(&client));
    return wrap(env, client);
}

#define CLIENT_ARGS(count) \
    napi_value argv[count]; \
    if (!args(env, info, argv, count)) return fail(env, "InvalidArguments"); \
    Holder *h = handle(env, argv[0]); \
    if (!h || !h->client) return fail(env, "ClientClosed")

static napi_value close_client(napi_env env, napi_callback_info info) {
    CLIENT_ARGS(1);
    lyune_client_destroy(h->client);
    h->client = NULL;
    return NULL;
}

static napi_value poll(napi_env env, napi_callback_info info) {
    CLIENT_ARGS(1);
    uint8_t ready;
    CORE(lyune_client_poll(h->client, &ready));
    napi_value result;
    CHECK(napi_get_boolean(env, ready, &result));
    return result;
}

static bool buffer(napi_env env, napi_value v, const uint8_t **p, size_t *len) {
    bool is_buffer = false;
    void *bytes;
    if (napi_is_buffer(env, v, &is_buffer) != napi_ok || !is_buffer ||
        napi_get_buffer_info(env, v, &bytes, len) != napi_ok) return false;
    *p = bytes;
    return true;
}

static bool uint64_arg(napi_env env, napi_value v, uint64_t *out) {
    bool exact;
    return napi_get_value_bigint_uint64(env, v, out, &exact) == napi_ok && exact;
}

static napi_value stream_id(napi_env env, uint64_t id) {
    napi_value result;
    CHECK(napi_create_bigint_uint64(env, id, &result));
    return result;
}

static napi_value request(napi_env env, napi_callback_info info) {
    CLIENT_ARGS(6);
    uint32_t dest, group, key, mode;
    const uint8_t *bytes;
    size_t len;
    if (!number(env, argv[1], 1, &dest) || !number(env, argv[2], 255, &group) ||
        !number(env, argv[3], 255, &key) || !number(env, argv[4], 1, &mode) ||
        !buffer(env, argv[5], &bytes, &len)) return fail(env, "InvalidRequest");
    uint64_t id;
    CORE(lyune_client_request(h->client, dest, group, key, mode, bytes, len, &id));
    return stream_id(env, id);
}

static napi_value control(napi_env env, napi_callback_info info) {
    CLIENT_ARGS(3);
    uint32_t kind;
    const uint8_t *bytes;
    size_t len;
    if (!number(env, argv[1], 255, &kind) || !buffer(env, argv[2], &bytes, &len))
        return fail(env, "InvalidControl");
    uint64_t id;
    CORE(lyune_client_control(h->client, kind, bytes, len, &id));
    return stream_id(env, id);
}

static napi_value open_stream(napi_env env, napi_callback_info info) {
    CLIENT_ARGS(6);
    uint32_t group, key, mode;
    bool final;
    const uint8_t *bytes;
    size_t len;
    if (!number(env, argv[1], 255, &group) || !number(env, argv[2], 255, &key) ||
        !number(env, argv[3], 1, &mode) || napi_get_value_bool(env, argv[4], &final) != napi_ok ||
        !buffer(env, argv[5], &bytes, &len)) return fail(env, "InvalidStream");
    uint64_t id;
    CORE(lyune_client_open_stream(h->client, group, key, mode, final, bytes, len, &id));
    return stream_id(env, id);
}

static napi_value write_stream(napi_env env, napi_callback_info info) {
    CLIENT_ARGS(4);
    uint64_t id;
    bool final;
    const uint8_t *bytes;
    size_t len;
    if (!uint64_arg(env, argv[1], &id) || napi_get_value_bool(env, argv[2], &final) != napi_ok ||
        !buffer(env, argv[3], &bytes, &len)) return fail(env, "InvalidChunk");
    CORE(lyune_client_write_stream(h->client, id, final, bytes, len));
    return NULL;
}

static napi_value stream_pushes(napi_env env, napi_callback_info info) {
    CLIENT_ARGS(2);
    bool enabled;
    if (napi_get_value_bool(env, argv[1], &enabled) != napi_ok) return fail(env, "InvalidBoolean");
    CORE(lyune_client_stream_pushes(h->client, enabled));
    return NULL;
}

static napi_value bind_channel(napi_env env, napi_callback_info info) {
    CLIENT_ARGS(3);
    uint32_t channel;
    uint64_t group, id;
    if (!number(env, argv[1], 255, &channel) || !uint64_arg(env, argv[2], &group))
        return fail(env, "InvalidBinding");
    CORE(lyune_client_bind_channel(h->client, channel, group, &id));
    return stream_id(env, id);
}

static napi_value unbind_channel(napi_env env, napi_callback_info info) {
    CLIENT_ARGS(2);
    uint32_t channel;
    uint64_t id;
    if (!number(env, argv[1], 255, &channel)) return fail(env, "InvalidChannel");
    CORE(lyune_client_unbind_channel(h->client, channel, &id));
    return stream_id(env, id);
}

static napi_value send_datagram(napi_env env, napi_callback_info info) {
    CLIENT_ARGS(3);
    uint32_t channel;
    const uint8_t *bytes;
    size_t len;
    if (!number(env, argv[1], 255, &channel) || !buffer(env, argv[2], &bytes, &len))
        return fail(env, "InvalidDatagram");
    CORE(lyune_client_send_datagram(h->client, channel, bytes, len));
    return NULL;
}

static napi_value cancel(napi_env env, napi_callback_info info) {
    CLIENT_ARGS(2);
    uint64_t id;
    if (!uint64_arg(env, argv[1], &id)) return fail(env, "InvalidStreamId");
    CORE(lyune_client_cancel(h->client, id));
    return NULL;
}

static napi_value feed(napi_env env, napi_callback_info info) {
    CLIENT_ARGS(2);
    const uint8_t *bytes;
    size_t len;
    if (!buffer(env, argv[1], &bytes, &len)) return fail(env, "ExpectedBuffer");
    CORE(lyune_client_feed_wss(h->client, bytes, len));
    return NULL;
}

static napi_value next(napi_env env, napi_callback_info info) {
    CLIENT_ARGS(1);
    lyune_event m;
    if (!lyune_client_peek(h->client, &m)) return NULL;
    napi_value obj, v;
    CHECK(napi_create_object(env, &obj));
#define FIELD(key, make) do { CHECK(make); CHECK(napi_set_named_property(env, obj, key, v)); } while (0)
    FIELD("kind", napi_create_uint32(env, m.kind, &v));
    FIELD("streamId", napi_create_bigint_uint64(env, m.stream_id, &v));
    FIELD("destId", napi_create_bigint_uint64(env, m.dest_id, &v));
    FIELD("ttlSeconds", napi_create_uint32(env, m.ttl_seconds, &v));
    FIELD("errorCode", napi_create_bigint_uint64(env, m.error_code, &v));
    FIELD("dest", napi_create_uint32(env, m.dest, &v));
    FIELD("group", napi_create_uint32(env, m.group, &v));
    FIELD("routeKey", napi_create_uint32(env, m.route_key, &v));
    FIELD("body", napi_create_buffer_copy(env, m.len, m.data, NULL, &v));
    if (m.kind == LYUNE_EPHEMERAL) {
        uint8_t channel;
        const uint8_t *payload;
        size_t len;
        if (!lyune_client_decode_datagram(m.data, m.len, &channel, &payload, &len)) {
            FIELD("channel", napi_create_uint32(env, channel, &v));
            FIELD("payloadOffset", napi_create_uint32(env, (uint32_t)(m.len - len), &v));
        }
    }
    lyune_client_pop(h->client);
    return obj;
}

/* Derive the numeric constants from the installed header. */
typedef struct { const char *name; uint32_t kind; } NamedCode;

static napi_value codes(napi_env env, const NamedCode *table, size_t count) {
    napi_value result;
    CHECK(napi_create_object(env, &result));
    for (size_t i = 0; i < count; ++i) {
        napi_value value;
        CHECK(napi_create_uint32(env, table[i].kind, &value));
        CHECK(napi_set_named_property(env, result, table[i].name, value));
    }
    CHECK(napi_object_freeze(env, result));
    return result;
}

NAPI_MODULE_INIT() {
    static const NamedCode controls[] = {
        {"HEARTBEAT", LYUNE_HEARTBEAT},
        {"HEARTBEAT_ACK", LYUNE_HEARTBEAT_ACK},
        {"PING", LYUNE_PING},
        {"PONG", LYUNE_PONG},
        {"AUTH_REQUEST", LYUNE_AUTH_REQUEST},
        {"AUTH_SUCCESS", LYUNE_AUTH_SUCCESS},
        {"AUTH_FAILURE", LYUNE_AUTH_FAILURE},
        {"KICK_OFF", LYUNE_KICK_OFF},
        {"DISCONNECT", LYUNE_DISCONNECT},
        {"FORCE_CLOSE", LYUNE_FORCE_CLOSE},
        {"REDIRECT", LYUNE_REDIRECT},
        {"BIND_CHANNEL", LYUNE_BIND_CHANNEL},
        {"UNBIND_CHANNEL", LYUNE_UNBIND_CHANNEL},
        {"GATEWAY_ERROR", LYUNE_GATEWAY_ERROR},
    };
    static const NamedCode events[] = {
        {"RESPONSE", LYUNE_RESPONSE}, {"PUSH", LYUNE_PUSH}, {"REJECTED", LYUNE_REJECTED},
        {"RESET", LYUNE_RESET}, {"WIRE", LYUNE_WSS_WRITE}, {"ACCEPTED", LYUNE_ACCEPTED},
        {"EPHEMERAL", LYUNE_EPHEMERAL}, {"CHUNK", LYUNE_CHUNK},
        {"END", LYUNE_STREAM_END}, {"STOPPED", LYUNE_STOPPED},
        {"PUSH_CHUNK", LYUNE_PUSH_CHUNK}, {"PUSH_END", LYUNE_PUSH_END},
        {"OVERFLOW", LYUNE_OVERFLOW},
    };
    if (lyune_client_abi_version() != 1) return fail(env, "UnsupportedClientABI");
#define METHOD(name, fn) { name, NULL, fn, NULL, NULL, NULL, napi_default, NULL }
    napi_property_descriptor methods[] = {
        METHOD("raw", raw), METHOD("wss", wss), METHOD("close", close_client), METHOD("poll", poll),
        METHOD("control", control), METHOD("openStream", open_stream), METHOD("writeStream", write_stream),
        METHOD("streamPushes", stream_pushes), METHOD("bindChannel", bind_channel),
        METHOD("unbindChannel", unbind_channel), METHOD("sendDatagram", send_datagram),
        METHOD("request", request), METHOD("cancel", cancel), METHOD("feed", feed), METHOD("next", next)
    };
    CHECK(napi_define_properties(env, exports, sizeof(methods)/sizeof(methods[0]), methods));
    napi_value control_codes = codes(env, controls, sizeof(controls)/sizeof(controls[0]));
    if (!control_codes) return NULL;
    CHECK(napi_set_named_property(env, exports, "controls", control_codes));
    napi_value kinds = codes(env, events, sizeof(events)/sizeof(events[0]));
    if (!kinds) return NULL;
    CHECK(napi_set_named_property(env, exports, "events", kinds));
    return exports;
}
