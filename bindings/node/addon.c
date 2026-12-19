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
    napi_value result;
    CHECK(napi_create_bigint_uint64(env, id, &result));
    return result;
}

static napi_value cancel(napi_env env, napi_callback_info info) {
    CLIENT_ARGS(2);
    uint64_t id;
    bool exact;
    if (napi_get_value_bigint_uint64(env, argv[1], &id, &exact) != napi_ok || !exact)
        return fail(env, "InvalidStreamId");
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
    lyune_client_pop(h->client);
    return obj;
}

/* Read event codes from the ABI header so JavaScript never guesses their order. */
static napi_value event_kinds(napi_env env) {
    static const struct { const char *name; enum lyune_event_kind kind; } table[] = {
        {"RESPONSE", LYUNE_RESPONSE}, {"PUSH", LYUNE_PUSH}, {"REJECTED", LYUNE_REJECTED},
        {"RESET", LYUNE_RESET}, {"WIRE", LYUNE_WSS_WRITE}, {"ACCEPTED", LYUNE_ACCEPTED},
        {"EPHEMERAL", LYUNE_EPHEMERAL},
    };
    napi_value kinds;
    CHECK(napi_create_object(env, &kinds));
    for (size_t i = 0; i < sizeof(table) / sizeof(table[0]); ++i) {
        napi_value code;
        CHECK(napi_create_uint32(env, table[i].kind, &code));
        CHECK(napi_set_named_property(env, kinds, table[i].name, code));
    }
    return kinds;
}

NAPI_MODULE_INIT() {
    if (lyune_client_abi_version() != 1) return fail(env, "UnsupportedClientABI");
#define METHOD(name, fn) { name, NULL, fn, NULL, NULL, NULL, napi_default, NULL }
    napi_property_descriptor methods[] = {
        METHOD("raw", raw), METHOD("wss", wss), METHOD("close", close_client), METHOD("poll", poll),
        METHOD("request", request), METHOD("cancel", cancel), METHOD("feed", feed), METHOD("next", next)
    };
    CHECK(napi_define_properties(env, exports, sizeof(methods)/sizeof(methods[0]), methods));
    napi_value kinds = event_kinds(env);
    if (!kinds) return NULL;
    CHECK(napi_set_named_property(env, exports, "events", kinds));
    return exports;
}
