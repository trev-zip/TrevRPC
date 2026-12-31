/* Serves, and calls the server, through the C ABI in one process. The server has two queues that
 * take its calls and the client has its own, all of which this thread polls.
 *
 * usage: server CERTIFICATE KEY OTHER_CERTIFICATE OTHER_KEY */

#include <stdbool.h>

#include "common.h"

/* What the routes return in the events of their calls. */
enum { UNARY = 1, UPLOAD, DOWNLOAD, CHAT, STATE, ROUTES = 5 };

static const char *const PATHS[ROUTES] = {"/test.v1.Test/Unary", "/test.v1.Test/Upload",
                                          "/test.v1.Test/Download", "/test.v1.Test/Chat",
                                          "/test.v1.Test/State"};
static const uint32_t KINDS[ROUTES] = {
    TREVRPC_METHOD_KIND_UNARY, TREVRPC_METHOD_KIND_CLIENT_STREAMING,
    TREVRPC_METHOD_KIND_SERVER_STREAMING, TREVRPC_METHOD_KIND_BIDIRECTIONAL_STREAMING,
    TREVRPC_METHOD_KIND_BIDIRECTIONAL_STREAMING};

typedef struct Test {
    TrevrpcRuntime *runtime;
    TrevrpcQueue *queues[2]; /* of the server */
    TrevrpcQueue *client;
    TrevrpcMethod *methods[ROUTES];
    TrevrpcRoute routes[ROUTES];
    TrevrpcDevelopmentCertificate *certificate;
    char roots[8192];
    size_t roots_len;
    uint64_t server, channel;
    uint32_t port;
} Test;

static bool is(TrevrpcBytes actual, const char *expected) {
    return actual.len == strlen(expected) &&
           (actual.len == 0 || memcmp(actual.data, expected, actual.len) == 0);
}

/* Takes the last event of a server, and returns its code. */
static uint32_t stopped(TrevrpcQueue *queue, uint64_t server, const char *reason) {
    TrevrpcEvent event = next_kind(queue, TREVRPC_EVENT_KIND_SERVER_STOPPED, server);
    uint32_t code = event.code;
    char message[512] = "";
    CHECK(event.text.len < sizeof message);
    if (event.text.len) memcpy(message, event.text.data, event.text.len);
    if (!strstr(message, reason)) fprintf(stderr, "stopped: %s\n", message);
    CHECK(strstr(message, reason));
    trevrpc_event_release(&event);
    CHECK(trevrpc_server_stop(queue, server) == TREVRPC_RESULT_ENDED);
    return code;
}

/* Takes the next call of the server, which goes to `*queue`: the one of the two that has it. */
static TrevrpcEvent received(Test *test, uint64_t route, TrevrpcQueue **queue) {
    for (int waited = 0; waited < WAIT_MS; waited++) {
        *queue = test->queues[waited % 2];
        if (!*queue) continue;
        TrevrpcEvent event;
        size_t count;
        CHECK(trevrpc_queue_poll(*queue, &event, 1, 1, &count) == TREVRPC_RESULT_OK);
        if (count == 0) continue;
        if (event.kind != TREVRPC_EVENT_KIND_CALL_RECEIVED)
            fprintf(stderr, "event %d\n", (int)event.kind);
        CHECK(event.kind == TREVRPC_EVENT_KIND_CALL_RECEIVED);
        CHECK(event.user_data == route);
        return event;
    }
    CHECK(!"no call arrived");
    exit(1);
}

/* Starts a call, and takes it on the server. */
static uint64_t call(Test *test, uint64_t route, const char *request,
                     const TrevrpcCallOptions *options, TrevrpcQueue **queue, uint64_t *answer) {
    uint64_t handle;
    CHECK(trevrpc_call_start(test->client, test->channel, test->methods[route - 1], text(request),
                             options, &handle) == TREVRPC_RESULT_OK);
    TrevrpcEvent event = received(test, route, queue);
    *answer = event.handle;
    CHECK(is(event.message, request));
    trevrpc_event_release(&event);
    return handle;
}

static TrevrpcResult succeed(TrevrpcQueue *queue, uint64_t handle, const char *message) {
    TrevrpcCallEnd end = {0};
    end.message = text(message);
    return trevrpc_call_end(queue, handle, &end);
}

/* Takes the end of a client's call. */
static void ended(Test *test, uint64_t handle, uint32_t code, const char *message) {
    TrevrpcEvent event = next_kind(test->client, TREVRPC_EVENT_KIND_CALL_ENDED, handle);
    if (event.code != code) fprintf(stderr, "code %u\n", event.code);
    CHECK(event.code == code);
    CHECK(is(event.message, message));
    trevrpc_event_release(&event);
}

static void expect_message(TrevrpcQueue *queue, uint64_t handle, const char *expected) {
    TrevrpcEvent event = next_kind(queue, TREVRPC_EVENT_KIND_READABLE, handle);
    trevrpc_event_release(&event);
    TrevrpcMessages messages;
    CHECK(trevrpc_call_receive(queue, handle, &messages) == TREVRPC_RESULT_OK);
    CHECK(messages.len == 1 && is(messages.items[0].body, expected));
    CHECK(messages.items[0].first_byte_at == TREVRPC_UNKNOWN);
    trevrpc_messages_release(&messages);
}

/* Sends a message, once there is room for it. */
static void send(TrevrpcQueue *queue, uint64_t handle, const char *message) {
    TrevrpcResult sent;
    while ((sent = trevrpc_call_send(queue, handle, text(message), NULL)) ==
           TREVRPC_RESULT_WOULD_BLOCK) {
        TrevrpcEvent event = next(queue);
        CHECK(event.kind == TREVRPC_EVENT_KIND_SEND_READY && event.handle == handle);
    }
    CHECK(sent == TREVRPC_RESULT_OK);
}

static uint64_t start(Test *test, TrevrpcServerOptions options) {
    uint64_t server;
    options.address = text("127.0.0.1");
    options.development_certificate = test->certificate;
    options.user_data = 7;
    CHECK(trevrpc_server_start(test->queues[0], &options, &server) == TREVRPC_RESULT_OK);
    return server;
}

/* Connects a channel to `port` that trusts `roots` alone, or returns 0 if that fails. */
static uint64_t try_connect(Test *test, uint32_t port, TrevrpcBytes roots) {
    char url[64];
    uint64_t channel;
    snprintf(url, sizeof url, "https://127.0.0.1:%u", port);
    TrevrpcChannelOptions options = {0};
    options.url = text(url);
    options.root_certificates = roots;
    options.only_root_certificates = 1;
    options.transport = TREVRPC_TRANSPORT_QUIC;
    CHECK(trevrpc_channel_connect(test->client, &options, &channel) == TREVRPC_RESULT_OK);
    TrevrpcEvent event = next(test->client);
    bool connected = event.kind == TREVRPC_EVENT_KIND_CHANNEL_CONNECTED;
    CHECK(event.handle == channel);
    CHECK(connected || event.kind == TREVRPC_EVENT_KIND_CHANNEL_CLOSED);
    trevrpc_event_release(&event);
    return connected ? channel : 0;
}

static void connect(Test *test) {
    test->channel = try_connect(test, test->port, bytes(test->roots, test->roots_len));
    CHECK(test->channel);
}

static void disconnect(Test *test, uint64_t channel) {
    CHECK(trevrpc_channel_close(test->client, channel) == TREVRPC_RESULT_OK);
    TrevrpcEvent event = next_kind(test->client, TREVRPC_EVENT_KIND_CHANNEL_CLOSED, channel);
    trevrpc_event_release(&event);
}

/* The contents of a file, which nothing frees. */
static TrevrpcBytes read_file(const char *path) {
    enum { MOST = 16384 };
    char *data = malloc(MOST);
    FILE *file = fopen(path, "rb");
    CHECK(data && file);
    size_t len = fread(data, 1, MOST, file);
    CHECK(len > 0 && len < MOST && fclose(file) == 0);
    return bytes(data, len);
}

/* A certificate can be replaced while the server runs. */
static void test_renewal(Test *test, char **files) {
    TrevrpcQueue *queue = test->queues[0];
    TrevrpcBytes old = read_file(files[0]), old_key = read_file(files[1]);
    TrevrpcBytes new = read_file(files[2]), new_key = read_file(files[3]);
    TrevrpcServerOptions options = {0};
    options.address = text("127.0.0.1");
    options.no_tcp = 1;
    options.certificate = old;
    options.private_key = new_key;
    uint64_t server;
    CHECK(trevrpc_server_start(queue, &options, &server) == TREVRPC_RESULT_OK);
    CHECK(stopped(queue, server, "invalid certificate") == INVALID_ARGUMENT);

    options.private_key = old_key;
    CHECK(trevrpc_server_start(queue, &options, &server) == TREVRPC_RESULT_OK);
    TrevrpcEvent event = next_kind(queue, TREVRPC_EVENT_KIND_SERVER_LISTENING, server);
    trevrpc_event_release(&event);
    uint32_t port, tcp = 1;
    CHECK(trevrpc_server_ports(queue, server, &port, &tcp) == TREVRPC_RESULT_OK && tcp == 0);
    CHECK(!try_connect(test, port, new));
    uint64_t channel = try_connect(test, port, old);
    CHECK(channel);

    /* One that is no certificate leaves the old one. */
    CHECK(trevrpc_server_set_certificate(queue, server, new, old_key, NULL, 0) ==
          TREVRPC_RESULT_INVALID_ARGUMENT);
    disconnect(test, channel);
    channel = try_connect(test, port, old);
    CHECK(channel);
    CHECK(trevrpc_server_set_certificate(queue, server, new, new_key, NULL, 0) == TREVRPC_RESULT_OK);
    disconnect(test, channel);
    CHECK(!try_connect(test, port, old));
    channel = try_connect(test, port, new);
    CHECK(channel);
    disconnect(test, channel);
    CHECK(trevrpc_server_stop(queue, server) == TREVRPC_RESULT_OK);
    CHECK(stopped(queue, server, "") == 0);
}

static void listening(Test *test) {
    TrevrpcEvent event =
        next_kind(test->queues[0], TREVRPC_EVENT_KIND_SERVER_LISTENING, test->server);
    CHECK(event.user_data == 7);
    uint32_t udp = 0, tcp = 0;
    CHECK(trevrpc_server_ports(test->queues[0], test->server, &udp, &tcp) == TREVRPC_RESULT_OK);
    CHECK(udp != 0 && tcp != 0);
    CHECK(trevrpc_server_ports(test->queues[0], test->server, NULL, NULL) == TREVRPC_RESULT_OK);
    test->port = udp;
}

static void test_certificate(Test *test) {
    size_t len;
    CHECK(trevrpc_development_certificate_new(NULL, 0, &test->certificate) == TREVRPC_RESULT_OK);
    CHECK(trevrpc_development_certificate_pem(test->certificate, NULL, 0, &len) ==
          TREVRPC_RESULT_OK);
    CHECK(len > 0 && len <= sizeof test->roots);
    CHECK(trevrpc_development_certificate_pem(test->certificate, (uint8_t *)test->roots,
                                              sizeof test->roots,
                                              &test->roots_len) == TREVRPC_RESULT_OK);
    CHECK(test->roots_len == len && strncmp(test->roots, "-----BEGIN", 10) == 0);
    uint8_t hashes[2 * TREVRPC_HASH_LEN];
    CHECK(trevrpc_development_certificate_hashes(test->certificate, hashes) == TREVRPC_RESULT_OK);
    CHECK(memcmp(hashes, hashes + TREVRPC_HASH_LEN, TREVRPC_HASH_LEN) != 0);
}

/* What is wrong with a server's options is how it ends. */
static void test_options(Test *test) {
    TrevrpcQueue *queue = test->queues[0];
    TrevrpcServerOptions options = {0};
    uint64_t server;
    CHECK(trevrpc_server_start(queue, &options, &server) == TREVRPC_RESULT_OK);
    CHECK(stopped(queue, server, "certificate") == INVALID_ARGUMENT);

    options.address = text("localhost");
    options.development_certificate = test->certificate;
    CHECK(trevrpc_server_start(queue, &options, &server) == TREVRPC_RESULT_OK);
    CHECK(stopped(queue, server, "not an IP address") == INVALID_ARGUMENT);

    options.port = 65536;
    CHECK(trevrpc_server_start(queue, &options, &server) == TREVRPC_RESULT_INVALID_ARGUMENT);

    TrevrpcRoute twice[2] = {test->routes[0], test->routes[0]};
    TrevrpcServerOptions routes = {0};
    routes.routes = twice;
    routes.routes_len = 2;
    CHECK(stopped(queue, start(test, routes), "two routes for") == INVALID_ARGUMENT);

    TrevrpcBytes proxy = text("10.0.0.0/64");
    TrevrpcServerOptions proxies = {0};
    proxies.trusted_udp_proxies = &proxy;
    proxies.trusted_udp_proxies_len = 1;
    CHECK(stopped(queue, start(test, proxies), "not a network") == INVALID_ARGUMENT);

    TrevrpcServerOptions taken = {0};
    taken.port = test->port;
    CHECK(stopped(queue, start(test, taken), "cannot listen on UDP") == UNAVAILABLE);
    /* A development certificate replaces itself. */
    CHECK(trevrpc_server_set_certificate(queue, test->server, text("x"), text("y"), NULL, 0) ==
          TREVRPC_RESULT_INVALID_ARGUMENT);
}

static void test_unary(Test *test) {
    TrevrpcQueue *queue;
    TrevrpcMetadata metadata = {text("Test-Key"), text("value")};
    TrevrpcCallOptions options = {0};
    options.metadata = &metadata;
    options.metadata_len = 1;
    options.timeout_ms = 60000;
    options.has_priority = 1;
    options.urgency = 2;
    uint64_t handle;
    CHECK(trevrpc_call_start(test->client, test->channel, test->methods[UNARY - 1], text("hello"),
                             &options, &handle) == TREVRPC_RESULT_OK);
    TrevrpcEvent event = received(test, UNARY, &queue);
    uint64_t answer = event.handle;
    CHECK(is(event.message, "hello"));
    CHECK(event.headers_len == 1 && is(event.headers[0].key, "test-key") &&
          is(event.headers[0].value, "value"));
    CHECK(!event.http);
    trevrpc_event_release(&event);

    TrevrpcCallInfo info;
    CHECK(trevrpc_call_info(queue, answer, &info) == TREVRPC_RESULT_OK);
    CHECK(info.transport == TREVRPC_TRANSPORT_QUIC && !info.early_data);
    CHECK(info.address_len == 4 && memcmp(info.address, "\x7f\0\0\1", 4) == 0 && info.port);
    CHECK(info.has_priority && info.urgency == 2 && !info.incremental);
    CHECK(info.time_left > 0 && info.time_left <= 60000000000);
    TrevrpcStats stats;
    CHECK(trevrpc_call_stats(queue, answer, &stats) == TREVRPC_RESULT_OK);
    CHECK(stats.transport == TREVRPC_TRANSPORT_QUIC && stats.bytes_sent > 0);
    TrevrpcRequestsReceived counts;
    CHECK(trevrpc_call_requests_received(queue, answer, NULL) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_call_requests_received(queue, 99, &counts) == TREVRPC_RESULT_ENDED);
    CHECK(trevrpc_call_requests_received(queue, answer, &counts) == TREVRPC_RESULT_OK);
    CHECK(counts.datagrams == 0 && counts.message_streams == 0);

    /* It has its only messages in its events. */
    TrevrpcMessages messages;
    CHECK(trevrpc_call_receive(queue, answer, &messages) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_call_send(queue, answer, text("x"), NULL) == TREVRPC_RESULT_FINISHED);
    CHECK(trevrpc_call_finish(queue, answer) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_call_cancel(queue, answer) == TREVRPC_RESULT_INVALID_ARGUMENT);
    /* It is no HTTP request. */
    CHECK(trevrpc_http_respond(queue, answer, 200, NULL, 0) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_http_respond(queue, 99, 200, NULL, 0) == TREVRPC_RESULT_ENDED);

    TrevrpcMetadata invalid = {text("no spaces"), text("value")};
    CHECK(trevrpc_call_send_headers(queue, answer, &invalid, 1) ==
          TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_call_send_headers(queue, answer, &metadata, 1) == TREVRPC_RESULT_OK);
    CHECK(trevrpc_call_send_headers(queue, answer, &metadata, 1) == TREVRPC_RESULT_FINISHED);
    TrevrpcCallEnd end = {0};
    end.message = text("hi");
    end.trailers = &invalid;
    end.trailers_len = 1;
    CHECK(trevrpc_call_end(queue, answer, &end) == TREVRPC_RESULT_INVALID_ARGUMENT);
    end.trailers = &metadata;
    CHECK(trevrpc_call_end(queue, answer, &end) == TREVRPC_RESULT_OK);
    CHECK(trevrpc_call_end(queue, answer, &end) == TREVRPC_RESULT_ENDED);
    CHECK(trevrpc_call_info(queue, answer, &info) == TREVRPC_RESULT_ENDED);

    event = next_kind(test->client, TREVRPC_EVENT_KIND_CALL_ENDED, handle);
    CHECK(event.code == 0 && is(event.message, "hi"));
    CHECK(event.headers_len == 1 && is(event.headers[0].key, "test-key"));
    CHECK(event.trailers_len == 1 && is(event.trailers[0].value, "value"));
    trevrpc_event_release(&event);

    /* An empty response is one, too. */
    handle = call(test, UNARY, "", NULL, &queue, &answer);
    CHECK(trevrpc_call_end(queue, answer, NULL) == TREVRPC_RESULT_OK);
    ended(test, handle, 0, "");
}

static void test_failure(Test *test) {
    TrevrpcQueue *queue;
    uint64_t answer, handle = call(test, UNARY, "fail", NULL, &queue, &answer);
    TrevrpcMetadata trailer = {text("test-key"), text("value")};
    TrevrpcMetadata detail = {text("test.v1.Detail"), text("\x0a\x01x")};
    TrevrpcCallEnd end = {RESOURCE_EXHAUSTED, text("too much"), {0}, &trailer, 1, &detail, 1};
    CHECK(trevrpc_call_end(queue, answer, &end) == TREVRPC_RESULT_OK);
    TrevrpcEvent event = next_kind(test->client, TREVRPC_EVENT_KIND_CALL_ENDED, handle);
    CHECK(event.code == RESOURCE_EXHAUSTED && is(event.text, "too much"));
    CHECK(event.trailers_len == 1 && is(event.trailers[0].key, "test-key"));
    CHECK(event.details_len == 1 && is(event.details[0].key, "test.v1.Detail"));
    CHECK(is(event.details[0].value, "\x0a\x01x"));
    trevrpc_event_release(&event);
}

static void test_upload(Test *test) {
    TrevrpcQueue *queue;
    uint64_t answer, handle = call(test, UPLOAD, "", NULL, &queue, &answer);
    send(test->client, handle, "one");
    expect_message(queue, answer, "one");
    send(test->client, handle, "two");
    expect_message(queue, answer, "two");
    CHECK(trevrpc_call_finish(test->client, handle) == TREVRPC_RESULT_OK);
    TrevrpcEvent event = next_kind(queue, TREVRPC_EVENT_KIND_REQUESTS_ENDED, answer);
    CHECK(event.code == 0 && event.user_data == UPLOAD);
    trevrpc_event_release(&event);
    /* There are no more, and no other event says so. */
    TrevrpcMessages messages;
    CHECK(trevrpc_call_receive(queue, answer, &messages) == TREVRPC_RESULT_OK);
    CHECK(messages.len == 0);
    size_t count;
    CHECK(trevrpc_queue_poll(queue, &event, 1, 20, &count) == TREVRPC_RESULT_OK && count == 0);
    CHECK(succeed(queue, answer, "three") == TREVRPC_RESULT_OK);
    expect_message(test->client, handle, "three");
    ended(test, handle, 0, "");
}

/* The server sends more than the client reads ahead, and hears when there is room. */
static void test_download(Test *test) {
    enum { COUNT = 50000 };
    static uint8_t body[1000];
    TrevrpcQueue *queue;
    uint64_t answer, handle = call(test, DOWNLOAD, "many", NULL, &queue, &answer);
    size_t sent = 0, taken = 0, refused = 0;
    bool room = true, over = false;
    TrevrpcMessages messages;
    CHECK(trevrpc_call_receive(queue, answer, &messages) == TREVRPC_RESULT_INVALID_ARGUMENT);
    while (!over) {
        while (room && sent < COUNT) {
            memcpy(body, &sent, sizeof sent);
            TrevrpcResult result =
                trevrpc_call_send(queue, answer, bytes(body, sizeof body), NULL);
            if (result == TREVRPC_RESULT_WOULD_BLOCK) {
                room = false;
                refused++;
            } else {
                CHECK(result == TREVRPC_RESULT_OK);
                if (++sent == COUNT) {
                    CHECK(succeed(queue, answer, "x") == TREVRPC_RESULT_INVALID_ARGUMENT);
                    CHECK(trevrpc_call_end(queue, answer, NULL) == TREVRPC_RESULT_OK);
                }
            }
        }
        TrevrpcEvent event;
        size_t count;
        CHECK(trevrpc_queue_poll(queue, &event, 1, 0, &count) == TREVRPC_RESULT_OK);
        if (count) {
            CHECK(event.kind == TREVRPC_EVENT_KIND_SEND_READY && event.handle == answer);
            room = true;
        }
        CHECK(trevrpc_queue_poll(test->client, &event, 1, 0, &count) == TREVRPC_RESULT_OK);
        if (!count) continue;
        CHECK(event.handle == handle);
        if (event.kind == TREVRPC_EVENT_KIND_READABLE) {
            CHECK(trevrpc_call_receive(test->client, handle, &messages) == TREVRPC_RESULT_OK);
            for (size_t index = 0; index < messages.len; index++, taken++) {
                CHECK(messages.items[index].body.len == sizeof body);
                CHECK(memcmp(messages.items[index].body.data, &taken, sizeof taken) == 0);
            }
            trevrpc_messages_release(&messages);
        } else {
            CHECK(event.kind == TREVRPC_EVENT_KIND_CALL_ENDED && event.code == 0);
            over = true;
        }
        trevrpc_event_release(&event);
    }
    CHECK(taken == COUNT && refused > 0);
}

static void test_chat(Test *test) {
    TrevrpcQueue *queue;
    uint64_t answer, handle = call(test, CHAT, "", NULL, &queue, &answer);
    /* The response headers go out before a message does. */
    TrevrpcMetadata header = {text("test-key"), text("value")};
    CHECK(trevrpc_call_send_headers(queue, answer, &header, 1) == TREVRPC_RESULT_OK);
    TrevrpcEvent event = next_kind(test->client, TREVRPC_EVENT_KIND_HEADERS, handle);
    CHECK(event.headers_len == 1 && is(event.headers[0].value, "value"));
    trevrpc_event_release(&event);
    for (int turn = 0; turn < 100; turn++) {
        send(test->client, handle, "ping");
        expect_message(queue, answer, "ping");
        send(queue, answer, "pong");
        expect_message(test->client, handle, "pong");
    }
    CHECK(trevrpc_call_set_priority(queue, answer, 1, 0) == TREVRPC_RESULT_OK);
    CHECK(trevrpc_call_finish(test->client, handle) == TREVRPC_RESULT_OK);
    event = next_kind(queue, TREVRPC_EVENT_KIND_REQUESTS_ENDED, answer);
    CHECK(event.code == 0);
    TrevrpcCallEnd end = {0};
    end.code = RESOURCE_EXHAUSTED;
    CHECK(trevrpc_call_end(queue, answer, &end) == TREVRPC_RESULT_OK);
    ended(test, handle, RESOURCE_EXHAUSTED, "");
}

/* Messages on streams of their own, which newer ones replace. */
static void test_state(Test *test) {
    TrevrpcQueue *queue;
    uint64_t answer, handle = call(test, STATE, "", NULL, &queue, &answer);
    TrevrpcMessageOptions options = {0};
    for (options.group = 1; options.group <= 200; options.group++) {
        CHECK(trevrpc_call_supersede(queue, answer, options.group, 0) == TREVRPC_RESULT_OK);
        uint8_t tick = (uint8_t)options.group;
        TrevrpcResult sent;
        while ((sent = trevrpc_call_send(queue, answer, bytes(&tick, 1), &options)) ==
               TREVRPC_RESULT_WOULD_BLOCK)
            trevrpc_event_release(&(TrevrpcEvent[]){next(queue)}[0]);
        CHECK(sent == TREVRPC_RESULT_OK);
    }
    CHECK(trevrpc_call_end(queue, answer, NULL) == TREVRPC_RESULT_OK);
    uint8_t newest = 0;
    for (;;) {
        TrevrpcEvent event = next(test->client);
        CHECK(event.handle == handle);
        if (event.kind == TREVRPC_EVENT_KIND_CALL_ENDED) {
            CHECK(event.code == 0);
            break;
        }
        TrevrpcMessages messages;
        CHECK(trevrpc_call_receive(test->client, handle, &messages) == TREVRPC_RESULT_OK);
        for (size_t index = 0; index < messages.len; index++)
            if (messages.items[index].body.data[0] > newest)
                newest = messages.items[index].body.data[0];
        trevrpc_messages_release(&messages);
    }
    CHECK(newest == 200);
}

/* A call that ends before its answer says why. */
static void test_cancelled(Test *test) {
    TrevrpcQueue *queue;
    uint64_t answer, handle = call(test, CHAT, "", NULL, &queue, &answer);
    CHECK(trevrpc_call_cancel(test->client, handle) == TREVRPC_RESULT_OK);
    ended(test, handle, CANCELLED, "");
    TrevrpcEvent event;
    /* Its requests may fail first. */
    do {
        event = next(queue);
        CHECK(event.handle == answer && event.user_data == CHAT);
        CHECK(event.kind == TREVRPC_EVENT_KIND_CALL_ENDED ||
              event.kind == TREVRPC_EVENT_KIND_REQUESTS_ENDED);
        CHECK(event.code != 0);
        trevrpc_event_release(&event);
    } while (event.kind != TREVRPC_EVENT_KIND_CALL_ENDED);
    CHECK(event.code == CANCELLED);
    CHECK(trevrpc_call_end(queue, answer, NULL) == TREVRPC_RESULT_ENDED);

    /* Long enough for the server to have it before. */
    TrevrpcCallOptions options = {0};
    options.timeout_ms = 2000;
    handle = call(test, UNARY, "slow", &options, &queue, &answer);
    ended(test, handle, DEADLINE_EXCEEDED, "");
    event = next_kind(queue, TREVRPC_EVENT_KIND_CALL_ENDED, answer);
    /* The client's cancellation can arrive before the server's own deadline passes. */
    bool expected = event.code == DEADLINE_EXCEEDED || event.code == CANCELLED;
    if (!expected) fprintf(stderr, "code %u\n", event.code);
    CHECK(expected);
    trevrpc_event_release(&event);
}

/* The calls take turns while the queues have as much to do, and those of a queue that is freed go to
 * the other. */
static void test_queues(Test *test) {
    uint64_t handles[4], answers[4];
    int calls[2] = {0};
    for (int index = 0; index < 4; index++) {
        TrevrpcQueue *queue;
        handles[index] = call(test, UNARY, "turn", NULL, &queue, &answers[index]);
        calls[queue == test->queues[1]]++;
        CHECK(succeed(queue, answers[index], "") == TREVRPC_RESULT_OK);
        ended(test, handles[index], 0, "");
    }
    CHECK(calls[0] == 2 && calls[1] == 2);

    /* Otherwise they go to the one that has less, as this one does until the call below is answered. */
    TrevrpcQueue *busy, *free;
    uint64_t computing, slow = call(test, UNARY, "slow", NULL, &busy, &computing);
    for (int index = 0; index < 4; index++) {
        uint64_t answer, handle = call(test, UNARY, "fast", NULL, &free, &answer);
        CHECK(free != busy);
        CHECK(succeed(free, answer, "") == TREVRPC_RESULT_OK);
        ended(test, handle, 0, "");
    }
    CHECK(succeed(busy, computing, "") == TREVRPC_RESULT_OK);
    ended(test, slow, 0, "");

    uint64_t held[2];
    for (int index = 0; index < 2; index++) {
        TrevrpcQueue *queue;
        handles[index] = call(test, UNARY, "held", NULL, &queue, &answers[index]);
        held[queue == test->queues[1]] = handles[index];
        if (queue == test->queues[0]) answers[2] = answers[index];
    }
    trevrpc_queue_free(test->queues[1]);
    test->queues[1] = NULL;
    ended(test, held[1], UNAVAILABLE, "");
    CHECK(succeed(test->queues[0], answers[2], "still here") == TREVRPC_RESULT_OK);
    ended(test, held[0], 0, "still here");
    for (int index = 0; index < 4; index++) {
        TrevrpcQueue *queue;
        uint64_t answer, handle = call(test, UNARY, "one queue", NULL, &queue, &answer);
        CHECK(succeed(queue, answer, "") == TREVRPC_RESULT_OK);
        ended(test, handle, 0, "");
    }
}

/* Stopping cancels the calls, and frees the port for the next server. */
static void test_stop(Test *test, TrevrpcServerOptions options) {
    TrevrpcQueue *queue;
    uint64_t answer, handle = call(test, UNARY, "running", NULL, &queue, &answer);
    CHECK(trevrpc_server_stop(test->queues[0], test->server) == TREVRPC_RESULT_OK);
    TrevrpcEvent event = next_kind(queue, TREVRPC_EVENT_KIND_CALL_ENDED, answer);
    CHECK(event.code == UNAVAILABLE);
    trevrpc_event_release(&event);
    event = next(test->client);
    while (event.kind == TREVRPC_EVENT_KIND_CHANNEL_DISCONNECTED) event = next(test->client);
    CHECK(event.kind == TREVRPC_EVENT_KIND_CALL_ENDED && event.handle == handle && event.code);
    trevrpc_event_release(&event);
    CHECK(stopped(test->queues[0], test->server, "") == 0);

    options.port = test->port;
    options.queues_len = 0;
    test->server = start(test, options);
    listening(test);
    CHECK(trevrpc_channel_close(test->client, test->channel) == TREVRPC_RESULT_OK);
    do {
        event = next(test->client);
        trevrpc_event_release(&event);
    } while (event.kind != TREVRPC_EVENT_KIND_CHANNEL_CLOSED);
    connect(test);
    handle = call(test, UNARY, "again", NULL, &queue, &answer);
    CHECK(succeed(queue, answer, "yes") == TREVRPC_RESULT_OK);
    ended(test, handle, 0, "yes");
}

/* Calls a method on a server that authorizes, and takes the question. */
static uint64_t ask(Test *test, uint64_t channel, const char *path, TrevrpcMethodKind kind,
                    const TrevrpcCallOptions *options, uint64_t *asked) {
    TrevrpcMethodOptions options_of_method = {0};
    options_of_method.path = text(path);
    options_of_method.kind = kind;
    TrevrpcMethod *method;
    CHECK(trevrpc_method_new(&options_of_method, &method) == TREVRPC_RESULT_OK);
    uint64_t handle;
    CHECK(trevrpc_call_start(test->client, channel, method, text(""), options, &handle) ==
          TREVRPC_RESULT_OK);
    trevrpc_method_free(method);
    TrevrpcEvent event = next(test->queues[0]);
    CHECK(event.kind == TREVRPC_EVENT_KIND_CALL_AUTHORIZE);
    CHECK(event.user_data == 7 && event.code == 0 && is(event.text, path));
    size_t metadata = options ? options->metadata_len : 0;
    CHECK(event.headers_len == metadata);
    if (metadata) CHECK(is(event.headers[0].key, "token") && is(event.headers[0].value, "abc"));
    *asked = event.handle;
    trevrpc_event_release(&event);
    TrevrpcCallInfo info;
    CHECK(trevrpc_call_info(test->queues[0], *asked, &info) == TREVRPC_RESULT_OK);
    CHECK(info.kind == (uint32_t)kind && info.transport == TREVRPC_TRANSPORT_QUIC);
    CHECK(info.address_len == 4 && memcmp(info.address, "\x7f\0\0\1", 4) == 0 && info.port);
    CHECK(!info.early_data && !info.has_priority);
    if (options)
        CHECK(info.time_left > 0 && info.time_left <= options->timeout_ms * 1000000ull);
    else
        CHECK(info.time_left == TREVRPC_UNKNOWN);
    return handle;
}

/* Nothing arrived that nobody asked about. */
static void quiet(TrevrpcQueue *queue) {
    TrevrpcEvent event;
    size_t count;
    CHECK(trevrpc_queue_poll(queue, &event, 1, 0, &count) == TREVRPC_RESULT_OK && count == 0);
}

/* The application authorizes calls before the server looks up their method. */
static void test_authorize(Test *test) {
    static const char MISSING[] = "/test.v1.Test/Missing";
    TrevrpcQueue *queue = test->queues[0];
    TrevrpcServerOptions options = {0};
    options.routes = test->routes;
    options.routes_len = ROUTES;
    options.authorize = 1;
    uint64_t server = start(test, options);
    TrevrpcEvent event = next_kind(queue, TREVRPC_EVENT_KIND_SERVER_LISTENING, server);
    uint32_t port;
    CHECK(trevrpc_server_ports(queue, server, &port, NULL) == TREVRPC_RESULT_OK);
    uint64_t channel = try_connect(test, port, bytes(test->roots, test->roots_len));
    CHECK(channel);

    /* One that is accepted has its handle already. */
    TrevrpcMetadata token = {text("token"), text("abc")};
    TrevrpcCallOptions call_options = {0};
    call_options.metadata = &token;
    call_options.metadata_len = 1;
    call_options.timeout_ms = 60000;
    uint64_t asked, handle = ask(test, channel, PATHS[UNARY - 1], TREVRPC_METHOD_KIND_UNARY,
                                 &call_options, &asked);
    TrevrpcMessages messages;
    TrevrpcStats stats;
    CHECK(trevrpc_call_receive(queue, asked, &messages) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_call_send(queue, asked, text("x"), NULL) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_call_send_headers(queue, asked, NULL, 0) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_call_finish(queue, asked) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_call_cancel(queue, asked) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_call_supersede(queue, asked, 1, 0) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_call_stats(queue, asked, &stats) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_call_await(queue, asked, 1) == TREVRPC_RESULT_INVALID_ARGUMENT);
    /* Only this accepts it. */
    CHECK(trevrpc_call_end(queue, asked, NULL) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_call_accept(test->client, handle) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_call_accept(queue, asked) == TREVRPC_RESULT_OK);
    event = next_kind(queue, TREVRPC_EVENT_KIND_CALL_RECEIVED, asked);
    CHECK(event.user_data == UNARY && event.headers_len == 1);
    trevrpc_event_release(&event);
    CHECK(trevrpc_call_accept(queue, asked) == TREVRPC_RESULT_FINISHED);
    CHECK(succeed(queue, asked, "yes") == TREVRPC_RESULT_OK);
    CHECK(trevrpc_call_accept(queue, asked) == TREVRPC_RESULT_ENDED);
    ended(test, handle, 0, "yes");

    /* Whoever is refused cannot tell which methods there are. */
    TrevrpcMetadata trailer = {text("why"), text("because")};
    TrevrpcCallEnd refusal = {0};
    refusal.code = UNAUTHENTICATED;
    refusal.text = text("who are you?");
    refusal.trailers = &trailer;
    refusal.trailers_len = 1;
    const char *paths[] = {PATHS[UNARY - 1], MISSING, PATHS[CHAT - 1], MISSING};
    for (int index = 0; index < 4; index++) {
        TrevrpcMethodKind kind = index < 2 ? TREVRPC_METHOD_KIND_UNARY
                                           : TREVRPC_METHOD_KIND_BIDIRECTIONAL_STREAMING;
        handle = ask(test, channel, paths[index], kind, NULL, &asked);
        CHECK(trevrpc_call_end(queue, asked, &refusal) == TREVRPC_RESULT_OK);
        CHECK(trevrpc_call_accept(queue, asked) == TREVRPC_RESULT_ENDED);
        event = next_kind(test->client, TREVRPC_EVENT_KIND_CALL_ENDED, handle);
        CHECK(event.code == UNAUTHENTICATED && is(event.text, "who are you?"));
        CHECK(event.trailers_len == 1 && is(event.trailers[0].value, "because"));
        trevrpc_event_release(&event);
    }
    quiet(queue);

    /* One that is accepted and has no method ends. */
    handle = ask(test, channel, MISSING, TREVRPC_METHOD_KIND_UNARY, NULL, &asked);
    CHECK(trevrpc_call_accept(queue, asked) == TREVRPC_RESULT_OK);
    event = next_kind(queue, TREVRPC_EVENT_KIND_CALL_ENDED, asked);
    CHECK(event.code == CANCELLED && event.user_data == 7);
    trevrpc_event_release(&event);
    ended(test, handle, UNIMPLEMENTED, "");

    /* One that ends before the decision says why. */
    handle = ask(test, channel, PATHS[CHAT - 1], TREVRPC_METHOD_KIND_BIDIRECTIONAL_STREAMING,
                 NULL, &asked);
    CHECK(trevrpc_call_cancel(test->client, handle) == TREVRPC_RESULT_OK);
    ended(test, handle, CANCELLED, "");
    event = next_kind(queue, TREVRPC_EVENT_KIND_CALL_ENDED, asked);
    CHECK(event.code == CANCELLED && event.user_data == 7);
    trevrpc_event_release(&event);
    CHECK(trevrpc_call_accept(queue, asked) == TREVRPC_RESULT_ENDED);

    /* Long enough for the server to have it before. */
    call_options.timeout_ms = 2000;
    handle = ask(test, channel, MISSING, TREVRPC_METHOD_KIND_UNARY, &call_options, &asked);
    ended(test, handle, DEADLINE_EXCEEDED, "");
    event = next_kind(queue, TREVRPC_EVENT_KIND_CALL_ENDED, asked);
    CHECK(event.code == DEADLINE_EXCEEDED || event.code == CANCELLED);
    trevrpc_event_release(&event);

    handle = ask(test, channel, PATHS[UNARY - 1], TREVRPC_METHOD_KIND_UNARY, NULL, &asked);
    CHECK(trevrpc_server_stop(queue, server) == TREVRPC_RESULT_OK);
    event = next_kind(queue, TREVRPC_EVENT_KIND_CALL_ENDED, asked);
    CHECK(event.code == UNAVAILABLE);
    trevrpc_event_release(&event);
    CHECK(stopped(queue, server, "") == 0);
    /* The end of the call and of its channel, in any order with the loss of the connection. */
    CHECK(trevrpc_channel_close(test->client, channel) == TREVRPC_RESULT_OK);
    bool call_over = false, closed = false;
    while (!call_over || !closed) {
        event = next(test->client);
        call_over |= event.kind == TREVRPC_EVENT_KIND_CALL_ENDED && event.handle == handle;
        closed |= event.kind == TREVRPC_EVENT_KIND_CHANNEL_CLOSED && event.handle == channel;
        trevrpc_event_release(&event);
    }
}

/* The idle timeout of the requests counts only while the handler says that it waits for one. */
static void test_idle(Test *test) {
    TrevrpcQueue *queue = test->queues[0];
    TrevrpcServerOptions options = {0};
    options.routes = test->routes;
    options.routes_len = ROUTES;
    options.stream_idle_timeout_ms = 1000;
    uint64_t server = start(test, options);
    TrevrpcEvent event = next_kind(queue, TREVRPC_EVENT_KIND_SERVER_LISTENING, server);
    uint32_t port;
    CHECK(trevrpc_server_ports(queue, server, &port, NULL) == TREVRPC_RESULT_OK);
    uint64_t handle, channel = try_connect(test, port, bytes(test->roots, test->roots_len));
    CHECK(channel);

    CHECK(trevrpc_call_start(test->client, channel, test->methods[UPLOAD - 1], text(""), NULL,
                             &handle) == TREVRPC_RESULT_OK);
    event = next(queue);
    CHECK(event.kind == TREVRPC_EVENT_KIND_CALL_RECEIVED && event.user_data == UPLOAD);
    uint64_t answer = event.handle;
    trevrpc_event_release(&event);
    send(test->client, handle, "one");
    expect_message(queue, answer, "one");

    /* It gives up, and takes its time. */
    CHECK(trevrpc_call_await(queue, answer, 1) == TREVRPC_RESULT_OK);
    CHECK(trevrpc_call_await(queue, answer, 0) == TREVRPC_RESULT_OK);
    size_t count;
    CHECK(trevrpc_queue_poll(queue, &event, 1, 2000, &count) == TREVRPC_RESULT_OK && count == 0);
    send(test->client, handle, "two");
    expect_message(queue, answer, "two");

    CHECK(trevrpc_call_await(queue, answer, 1) == TREVRPC_RESULT_OK);
    event = next_kind(queue, TREVRPC_EVENT_KIND_REQUESTS_ENDED, answer);
    CHECK(event.code == UNAVAILABLE && is(event.text, "request stream idle timeout"));
    trevrpc_event_release(&event);
    CHECK(trevrpc_call_await(queue, answer, 1) == TREVRPC_RESULT_OK);
    CHECK(succeed(queue, answer, "enough") == TREVRPC_RESULT_OK);
    expect_message(test->client, handle, "enough");
    ended(test, handle, 0, "");
    CHECK(trevrpc_call_await(queue, answer, 1) == TREVRPC_RESULT_ENDED);

    CHECK(trevrpc_channel_close(test->client, channel) == TREVRPC_RESULT_OK);
    do {
        event = next(test->client);
        trevrpc_event_release(&event);
    } while (event.kind != TREVRPC_EVENT_KIND_CHANNEL_CLOSED);
    CHECK(trevrpc_server_stop(queue, server) == TREVRPC_RESULT_OK);
    CHECK(stopped(queue, server, "") == 0);
}

/* Takes the reports of a call that started and finished, and returns the latter's. */
static TrevrpcEvent reported(TrevrpcQueue *queue, uint64_t server, const char *path, uint32_t kind,
                             uint32_t code) {
    static uint64_t last;
    TrevrpcEvent event = next_kind(queue, TREVRPC_EVENT_KIND_CALL_STARTED, server);
    CHECK(event.user_data == 7 && event.code == 0 && event.report);
    uint64_t call = event.report->call;
    CHECK(call > last && event.report->elapsed == 0 && event.report->response_size == 0);
    last = call;
    trevrpc_event_release(&event);
    CHECK(!event.report);
    event = next_kind(queue, TREVRPC_EVENT_KIND_CALL_FINISHED, server);
    if (event.code != code) fprintf(stderr, "code %u\n", event.code);
    CHECK(event.user_data == 7 && event.code == code);
    const TrevrpcCallReport *report = event.report;
    CHECK(report && report->call == call && is(report->path, path) && report->kind == kind);
    CHECK(report->transport == TREVRPC_TRANSPORT_QUIC && report->port && !report->unreported);
    CHECK(report->address_len == 4 && memcmp(report->address, "\x7f\0\0\1", 4) == 0);
    CHECK(report->elapsed > 0 && report->elapsed != TREVRPC_UNKNOWN);
    return event;
}

/* A server reports its calls, in the queue that started it, which need not be the one that has them. */
static void test_metrics(Test *test) {
    static const char MISSING[] = "/test.v1.Test/Missing";
    TrevrpcQueue *queue = test->queues[0], *calls = trevrpc_queue_new(test->runtime);
    const TrevrpcQueue *queues[1] = {calls};
    TrevrpcServerOptions options = {0};
    options.routes = test->routes;
    options.routes_len = ROUTES;
    options.queues = queues;
    options.queues_len = 1;
    options.report_starts = options.report_ends = 1;
    uint64_t server = start(test, options);
    TrevrpcEvent event = next_kind(queue, TREVRPC_EVENT_KIND_SERVER_LISTENING, server);
    CHECK(!event.report);
    uint32_t port;
    CHECK(trevrpc_server_ports(queue, server, &port, NULL) == TREVRPC_RESULT_OK);
    uint64_t channel = try_connect(test, port, bytes(test->roots, test->roots_len));
    CHECK(channel);

    uint64_t handle;
    for (int fails = 0; fails < 2; fails++) {
        CHECK(trevrpc_call_start(test->client, channel, test->methods[UNARY - 1], text("hello"),
                                 NULL, &handle) == TREVRPC_RESULT_OK);
        event = next(calls);
        CHECK(event.kind == TREVRPC_EVENT_KIND_CALL_RECEIVED && !event.report);
        TrevrpcCallEnd end = {0};
        if (fails) {
            end.code = RESOURCE_EXHAUSTED;
            end.text = text("too much");
        } else {
            end.message = text("hi");
        }
        CHECK(trevrpc_call_end(calls, event.handle, &end) == TREVRPC_RESULT_OK);
        trevrpc_event_release(&event);
        ended(test, handle, end.code, fails ? "" : "hi");
        event = reported(queue, server, PATHS[UNARY - 1], TREVRPC_METHOD_KIND_UNARY, end.code);
        CHECK(event.report->registered && is(event.text, fails ? "too much" : ""));
        CHECK(event.report->request_size == 5);
        CHECK(event.report->response_size == (fails ? 0 : 2));
        trevrpc_event_release(&event);
    }

    /* One that no handler gets. */
    TrevrpcMethodOptions missing = {0};
    missing.path = text(MISSING);
    TrevrpcMethod *method;
    CHECK(trevrpc_method_new(&missing, &method) == TREVRPC_RESULT_OK);
    CHECK(trevrpc_call_start(test->client, channel, method, text(""), NULL, &handle) ==
          TREVRPC_RESULT_OK);
    trevrpc_method_free(method);
    ended(test, handle, UNIMPLEMENTED, "");
    event = reported(queue, server, MISSING, TREVRPC_METHOD_KIND_UNARY, UNIMPLEMENTED);
    CHECK(!event.report->registered);
    trevrpc_event_release(&event);

    /* One that its client cancels, and one that the server's end does. */
    for (int stops = 0; stops < 2; stops++) {
        CHECK(trevrpc_call_start(test->client, channel, test->methods[CHAT - 1], text(""), NULL,
                                 &handle) == TREVRPC_RESULT_OK);
        event = next(calls);
        while (event.kind != TREVRPC_EVENT_KIND_CALL_RECEIVED) {
            trevrpc_event_release(&event);
            event = next(calls);
        }
        trevrpc_event_release(&event);
        if (stops)
            CHECK(trevrpc_server_stop(queue, server) == TREVRPC_RESULT_OK);
        else
            CHECK(trevrpc_call_cancel(test->client, handle) == TREVRPC_RESULT_OK);
        event = reported(queue, server, PATHS[CHAT - 1],
                         TREVRPC_METHOD_KIND_BIDIRECTIONAL_STREAMING,
                         stops ? UNAVAILABLE : CANCELLED);
        trevrpc_event_release(&event);
    }
    CHECK(stopped(queue, server, "") == 0);
    quiet(queue);
    trevrpc_queue_free(calls);
    CHECK(trevrpc_channel_close(test->client, channel) == TREVRPC_RESULT_OK);
    do {
        event = next(test->client);
        trevrpc_event_release(&event);
    } while (event.kind != TREVRPC_EVENT_KIND_CHANNEL_CLOSED);
}

/* More reports than wait for an application that does not take them, which hears how many calls it
 * missed, and of the others twice. */
static void test_unreported(Test *test) {
    enum { CALLS = 10000, AT_ONCE = 50, MOST = 16384 };
    TrevrpcQueue *queue = test->queues[0];
    TrevrpcServerOptions options = {0};
    options.report_starts = options.report_ends = 1;
    uint64_t server = start(test, options);
    TrevrpcEvent event = next_kind(queue, TREVRPC_EVENT_KIND_SERVER_LISTENING, server);
    uint32_t port;
    CHECK(trevrpc_server_ports(queue, server, &port, NULL) == TREVRPC_RESULT_OK);
    uint64_t channel = try_connect(test, port, bytes(test->roots, test->roots_len));
    CHECK(channel);
    for (int calls = 0; calls < CALLS; calls += AT_ONCE) {
        for (int index = 0; index < AT_ONCE; index++) {
            uint64_t handle;
            CHECK(trevrpc_call_start(test->client, channel, test->methods[UNARY - 1], text(""),
                                     NULL, &handle) == TREVRPC_RESULT_OK);
        }
        for (int index = 0; index < AT_ONCE; index++) {
            event = next(test->client);
            CHECK(event.kind == TREVRPC_EVENT_KIND_CALL_ENDED && event.code == UNIMPLEMENTED);
            trevrpc_event_release(&event);
        }
    }
    CHECK(trevrpc_server_stop(queue, server) == TREVRPC_RESULT_OK);

    /* Every call has ended, so all of them were counted when the first report is taken. */
    uint64_t started = 0, finished = 0, unreported = 0, sum = 0;
    while ((event = next(queue)).kind != TREVRPC_EVENT_KIND_SERVER_STOPPED) {
        CHECK(event.handle == server && event.report);
        if (event.kind == TREVRPC_EVENT_KIND_CALL_STARTED) {
            started++;
            sum += event.report->call;
        } else {
            CHECK(event.kind == TREVRPC_EVENT_KIND_CALL_FINISHED);
            finished++;
            sum -= event.report->call;
        }
        CHECK(event.report->unreported >= unreported);
        unreported = event.report->unreported;
        trevrpc_event_release(&event);
    }
    CHECK(event.code == 0 && started == finished && sum == 0);
    CHECK(started + unreported == CALLS && unreported > 0);
    /* Besides the ends of the calls that ran when there was no more room. */
    CHECK(started + finished >= MOST && started + finished <= MOST + 2 * AT_ONCE);
    CHECK(trevrpc_channel_close(test->client, channel) == TREVRPC_RESULT_OK);
    do {
        event = next(test->client);
        trevrpc_event_release(&event);
    } while (event.kind != TREVRPC_EVENT_KIND_CHANNEL_CLOSED);
}

int main(int argc, char **argv) {
    static Test test;
    CHECK(argc == 5);
    test.runtime = trevrpc_runtime_new(0);
    CHECK(test.runtime);
    test.queues[0] = trevrpc_queue_new(test.runtime);
    test.queues[1] = trevrpc_queue_new(test.runtime);
    test.client = trevrpc_queue_new(test.runtime);
    for (int index = 0; index < ROUTES; index++) {
        TrevrpcMethodOptions method = {0};
        method.path = text(PATHS[index]);
        method.kind = KINDS[index];
        if (index + 1 == STATE)
            method.request_delivery = method.response_delivery = TREVRPC_DELIVERY_DROPPABLE;
        CHECK(trevrpc_method_new(&method, &test.methods[index]) == TREVRPC_RESULT_OK);
        test.routes[index].method = test.methods[index];
        test.routes[index].user_data = (uint64_t)index + 1;
    }
    test_certificate(&test);

    TrevrpcServerOptions options = {0};
    const TrevrpcQueue *queues[2] = {test.queues[0], test.queues[1]};
    options.routes = test.routes;
    options.routes_len = ROUTES;
    options.queues = queues;
    options.queues_len = 2;
    test.server = start(&test, options);
    listening(&test);
    connect(&test);

    test_options(&test);
    test_renewal(&test, argv + 1);
    test_unary(&test);
    test_failure(&test);
    test_upload(&test);
    test_download(&test);
    test_chat(&test);
    test_state(&test);
    test_cancelled(&test);
    test_queues(&test);
    test_stop(&test, options);
    test_authorize(&test);
    test_idle(&test);
    test_metrics(&test);
    test_unreported(&test);

    /* With a call that nobody answered, and one that nobody took. */
    TrevrpcQueue *queue;
    uint64_t answer;
    call(&test, CHAT, "", NULL, &queue, &answer);
    CHECK(trevrpc_call_start(test.client, test.channel, test.methods[0], text("late"), NULL,
                             &answer) == TREVRPC_RESULT_OK);
    trevrpc_queue_free(test.queues[0]);
    trevrpc_queue_free(test.client);
    trevrpc_runtime_free(test.runtime);
    for (int index = 0; index < ROUTES; index++) trevrpc_method_free(test.methods[index]);
    trevrpc_development_certificate_free(test.certificate);
    puts("ok");
    return 0;
}
