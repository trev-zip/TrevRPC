/* Drives the C ABI against an Echo server (interop/proto/interop.proto and unreliable.proto), as a
 * game would: everything happens on this thread, which polls for events.
 *
 * usage: client URL ROOTS.pem */

#include <dirent.h>
#include <pthread.h>
#include <signal.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "common.h"

enum { LARGE = 16 * 1024, ECHO_OVERHEAD = 6 };

/* An EchoRequest whose message, field 1, is `len` bytes, and whose count, field 2, asks for one
 * response. The length takes three varint bytes, so that any length fits the same header. */
static TrevrpcBytes echo(uint8_t *buffer, const char *message, size_t len) {
    buffer[0] = 0x0a;
    buffer[1] = (uint8_t)(len | 0x80);
    buffer[2] = (uint8_t)((len >> 7) | 0x80);
    buffer[3] = (uint8_t)((len >> 14) & 0x7f);
    memcpy(buffer + 4, message, len);
    buffer[len + 4] = 0x10;
    buffer[len + 5] = 1;
    return bytes(buffer, len + ECHO_OVERHEAD);
}

/* The length of the EchoResponse's message, which starts at `*message`. */
static size_t echoed(TrevrpcBytes body, const uint8_t **message) {
    CHECK(body.len >= 2 && body.data[0] == 0x0a);
    size_t len = 0, at = 1;
    for (int shift = 0;; shift += 7) {
        CHECK(at < body.len);
        len |= (size_t)(body.data[at] & 0x7f) << shift;
        if (!(body.data[at++] & 0x80)) break;
    }
    CHECK(at + len <= body.len);
    *message = body.data + at;
    return len;
}

/* Whether 10 seconds passed since `start`. */
static bool expired(struct timespec start) {
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return now.tv_sec - start.tv_sec > WAIT_MS / 1000;
}

static void expect_end(TrevrpcQueue *queue, uint64_t call, uint32_t code) {
    TrevrpcEvent event = next_kind(queue, TREVRPC_EVENT_KIND_CALL_ENDED, call);
    CHECK(event.code == code);
    trevrpc_event_release(&event);
    /* The handle is gone, and using it is harmless. */
    CHECK(trevrpc_call_cancel(queue, call) == TREVRPC_RESULT_ENDED);
}

/* Whether `body` is an EchoResponse with this message. */
static bool echoes(TrevrpcBytes body, const char *expected) {
    const uint8_t *message;
    return echoed(body, &message) == strlen(expected) &&
           memcmp(message, expected, strlen(expected)) == 0;
}

/* Takes the messages of a call that said it has some. */
static TrevrpcMessages receive(TrevrpcQueue *queue, uint64_t call) {
    TrevrpcMessages messages;
    CHECK(trevrpc_call_receive(queue, call, &messages) == TREVRPC_RESULT_OK);
    return messages;
}

/* Takes the one message of a call that comes next. */
static void expect_echo(TrevrpcQueue *queue, uint64_t call, const char *expected) {
    TrevrpcEvent event = next_kind(queue, TREVRPC_EVENT_KIND_READABLE, call);
    trevrpc_event_release(&event);
    TrevrpcMessages messages = receive(queue, call);
    CHECK(messages.len == 1);
    CHECK(echoes(messages.items[0].body, expected));
    CHECK(messages.items[0].first_byte_at == TREVRPC_UNKNOWN);
    trevrpc_messages_release(&messages);
    trevrpc_messages_release(&messages); /* does nothing */
    CHECK(messages.items == NULL && messages.len == 0);
}

/* Takes the successful end of a unary call. */
static void expect_response(TrevrpcQueue *queue, uint64_t call, const char *expected) {
    TrevrpcEvent event = next_kind(queue, TREVRPC_EVENT_KIND_CALL_ENDED, call);
    CHECK(event.code == 0 && echoes(event.message, expected));
    trevrpc_event_release(&event);
    trevrpc_event_release(&event); /* does nothing */
    CHECK(event.message.data == NULL);
}

/* Sends a message once the call has room. */
static void send(TrevrpcQueue *queue, uint64_t call, TrevrpcBytes message) {
    for (int refused = 0; refused < WAIT_MS; refused++) {
        TrevrpcResult result = trevrpc_call_send(queue, call, message, NULL);
        if (result == TREVRPC_RESULT_OK) return;
        CHECK(result == TREVRPC_RESULT_WOULD_BLOCK);
        nanosleep(&(struct timespec){0, 1000 * 1000}, NULL);
    }
    CHECK(!"the call has room");
}

static TrevrpcMethod *method(const char *path, uint32_t kind, uint32_t delivery) {
    TrevrpcMethodOptions options = {0};
    TrevrpcMethod *result = NULL;
    options.path = text(path);
    options.kind = kind;
    options.request_type = text("trevrpc.interop.v1.EchoRequest");
    options.response_type = text("trevrpc.interop.v1.EchoResponse");
    options.request_delivery = delivery;
    options.response_delivery = delivery;
    CHECK(trevrpc_method_new(&options, &result) == TREVRPC_RESULT_OK && result != NULL);
    return result;
}

/* Starts a call of a method that only it is of. */
static uint64_t start(TrevrpcQueue *queue, uint64_t channel, const char *path, uint32_t kind,
                      TrevrpcBytes request, const TrevrpcCallOptions *options) {
    TrevrpcMethod *called = method(path, kind, TREVRPC_DELIVERY_RELIABLE);
    uint64_t call = 0;
    CHECK(trevrpc_call_start(queue, channel, called, request, options, &call) ==
          TREVRPC_RESULT_OK);
    trevrpc_method_free(called); /* the call goes on */
    return call;
}

#define ECHO_UNARY "/trevrpc.interop.v1.Echo/Unary"
#define ECHO_BIDI "/trevrpc.interop.v1.Echo/Bidi"

static uint64_t connect(TrevrpcQueue *queue, const char *url, TrevrpcBytes roots,
                        uint32_t congestion_control) {
    TrevrpcChannelOptions options = {0};
    uint64_t channel = 0;
    options.url = text(url);
    options.server_name = text("localhost");
    options.root_certificates = roots;
    options.transport = TREVRPC_TRANSPORT_QUIC;
    options.congestion_control = congestion_control;
    options.user_data = 7;
    CHECK(trevrpc_channel_connect(queue, &options, &channel) == TREVRPC_RESULT_OK);
    TrevrpcEvent event = next(queue);
    if (event.kind != TREVRPC_EVENT_KIND_CHANNEL_CONNECTED)
        fprintf(stderr, "code %u: %.*s\n", event.code, (int)event.text.len,
                (const char *)event.text.data);
    CHECK(event.kind == TREVRPC_EVENT_KIND_CHANNEL_CONNECTED);
    CHECK(event.handle == channel && event.user_data == 7);
    trevrpc_event_release(&event);
    return channel;
}

static uint64_t open_bidi(TrevrpcQueue *queue, uint64_t channel, const char *path,
                          uint32_t delivery) {
    TrevrpcMethod *called = method(path, TREVRPC_METHOD_KIND_BIDIRECTIONAL_STREAMING, delivery);
    uint64_t call = 0;
    CHECK(trevrpc_call_start(queue, channel, called, bytes(NULL, 0), NULL, &call) ==
          TREVRPC_RESULT_OK);
    trevrpc_method_free(called);
    return call;
}

static void test_arguments(TrevrpcQueue *queue) {
    TrevrpcChannelOptions options = {0};
    TrevrpcMethodOptions method_options = {0};
    TrevrpcMethod *called = NULL;
    TrevrpcEvent event;
    uint64_t channel, call;
    size_t count = 1;

    CHECK(trevrpc_abi_version() == TREVRPC_ABI_VERSION);
    CHECK(trevrpc_queue_poll(queue, &event, 1, 0, &count) == TREVRPC_RESULT_OK && count == 0);
    CHECK(trevrpc_queue_poll(NULL, &event, 1, 0, &count) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_channel_connect(queue, NULL, &channel) == TREVRPC_RESULT_INVALID_ARGUMENT);
    options.url = text("\xff");
    CHECK(trevrpc_channel_connect(queue, &options, &channel) == TREVRPC_RESULT_INVALID_ARGUMENT);
    options.url = text("https://localhost");
    options.congestion_control = 2;
    CHECK(trevrpc_channel_connect(queue, &options, &channel) == TREVRPC_RESULT_INVALID_ARGUMENT);
    options.congestion_control = TREVRPC_CONGESTION_CONTROL_CUBIC;
    options.transport = 3;
    CHECK(trevrpc_channel_connect(queue, &options, &channel) == TREVRPC_RESULT_INVALID_ARGUMENT);
    options.transport = TREVRPC_TRANSPORT_AUTO;
    options.tcp_port = 443; /* without a host */
    CHECK(trevrpc_channel_connect(queue, &options, &channel) == TREVRPC_RESULT_INVALID_ARGUMENT);
    options.tcp_port = 0;

    CHECK(trevrpc_method_new(&method_options, &called) == TREVRPC_RESULT_INVALID_ARGUMENT);
    method_options.path = text(ECHO_BIDI);
    method_options.kind = 4;
    CHECK(trevrpc_method_new(&method_options, &called) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(called == NULL);
    CHECK(trevrpc_call_start(queue, 99, called, bytes(NULL, 0), NULL, &call) ==
          TREVRPC_RESULT_INVALID_ARGUMENT);
    method_options.kind = TREVRPC_METHOD_KIND_BIDIRECTIONAL_STREAMING;
    CHECK(trevrpc_method_new(&method_options, &called) == TREVRPC_RESULT_OK);
    CHECK(trevrpc_call_start(queue, 99, called, bytes(NULL, 0), NULL, &call) ==
          TREVRPC_RESULT_ENDED);
    trevrpc_method_free(called);
    trevrpc_method_free(NULL);
    CHECK(trevrpc_queue_new(NULL) == NULL);

    /* What only the connection attempt finds out comes with its event. */
    options.url = text("http://localhost");
    CHECK(trevrpc_channel_connect(queue, &options, &channel) == TREVRPC_RESULT_OK);
    event = next(queue);
    CHECK(event.kind == TREVRPC_EVENT_KIND_CHANNEL_CLOSED && event.handle == channel);
    CHECK(event.code == INVALID_ARGUMENT && event.text.len > 0);
    trevrpc_event_release(&event);
    CHECK(trevrpc_channel_close(queue, channel) == TREVRPC_RESULT_ENDED);

    /* So does a dictionary that is none. */
    TrevrpcDictionary dictionary = {text("not a dictionary"), NULL, 0};
    options.url = text("https://localhost");
    options.dictionaries = &dictionary;
    options.dictionaries_len = 1;
    CHECK(trevrpc_channel_connect(queue, &options, &channel) == TREVRPC_RESULT_OK);
    event = next_kind(queue, TREVRPC_EVENT_KIND_CHANNEL_CLOSED, channel);
    CHECK(event.code == INVALID_ARGUMENT);
    trevrpc_event_release(&event);
}

static void test_unary(TrevrpcQueue *queue, uint64_t channel) {
    uint8_t buffer[64];
    uint64_t call =
        start(queue, channel, ECHO_UNARY, TREVRPC_METHOD_KIND_UNARY, echo(buffer, "hello", 5), NULL);
    memset(buffer, 0, sizeof buffer); /* the request was copied */
    CHECK(trevrpc_call_send(queue, call, bytes(NULL, 0), NULL) == TREVRPC_RESULT_FINISHED);
    expect_response(queue, call, "hello");

    call = start(queue, channel, "/trevrpc.interop.v1.Echo/Missing", TREVRPC_METHOD_KIND_UNARY,
                 bytes(NULL, 0), NULL);
    expect_end(queue, call, UNIMPLEMENTED);
}

/* Whether `value` is the text `expected`. */
static bool is(TrevrpcBytes value, const char *expected) {
    return value.len == strlen(expected) && memcmp(value.data, expected, value.len) == 0;
}

/* Whether `entries` are one, whose value is `expected`. */
static bool is_entry(const TrevrpcMetadata *entries, size_t len, const char *key,
                     const char *expected) {
    return len == 1 && is(entries[0].key, key) && is(entries[0].value, expected);
}

/* Takes the end of a unary call whose metadata has `interop-header`, which the server answers with a
 * header and a trailer. */
static void expect_header(TrevrpcQueue *queue, uint64_t call, const char *expected) {
    TrevrpcEvent event = next_kind(queue, TREVRPC_EVENT_KIND_CALL_ENDED, call);
    CHECK(event.code == 0 && echoes(event.message, "hello"));
    CHECK(is_entry(event.headers, event.headers_len, "interop-header", expected));
    CHECK(is_entry(event.trailers, event.trailers_len, "interop-trailer", expected));
    trevrpc_event_release(&event);
    CHECK(event.headers == NULL && event.headers_len == 0);
}

static void test_metadata(TrevrpcQueue *queue, uint64_t channel) {
    TrevrpcMetadata metadata = {text("Interop-Header"), text("call")};
    TrevrpcCallOptions options = {0};
    uint8_t buffer[64];
    TrevrpcBytes request = echo(buffer, "hello", 5);
    uint32_t unary = TREVRPC_METHOD_KIND_UNARY;

    options.metadata = &metadata;
    options.metadata_len = 1;
    expect_header(queue, start(queue, channel, ECHO_UNARY, unary, request, &options), "call");

    /* A streaming call has its headers before the first message. */
    uint64_t call = start(queue, channel, ECHO_BIDI, TREVRPC_METHOD_KIND_BIDIRECTIONAL_STREAMING,
                          bytes(NULL, 0), &options);
    send(queue, call, request);
    CHECK(trevrpc_call_finish(queue, call) == TREVRPC_RESULT_OK);
    TrevrpcEvent event = next_kind(queue, TREVRPC_EVENT_KIND_HEADERS, call);
    CHECK(is_entry(event.headers, event.headers_len, "interop-header", "call"));
    trevrpc_event_release(&event);
    expect_echo(queue, call, "hello");
    event = next_kind(queue, TREVRPC_EVENT_KIND_CALL_ENDED, call);
    CHECK(event.code == 0);
    CHECK(is_entry(event.trailers, event.trailers_len, "interop-trailer", "call"));
    trevrpc_event_release(&event);

    /* The channel's metadata joins every call, and the call's own wins. */
    metadata.value = text("channel");
    CHECK(trevrpc_channel_set_metadata(queue, channel, &metadata, 1) == TREVRPC_RESULT_OK);
    expect_header(queue, start(queue, channel, ECHO_UNARY, unary, request, NULL), "channel");
    metadata.value = text("call");
    expect_header(queue, start(queue, channel, ECHO_UNARY, unary, request, &options), "call");
    CHECK(trevrpc_channel_set_metadata(queue, channel, NULL, 0) == TREVRPC_RESULT_OK);

    metadata.key = text("trevrpc-reserved");
    CHECK(trevrpc_channel_set_metadata(queue, channel, &metadata, 1) ==
          TREVRPC_RESULT_INVALID_ARGUMENT);
    expect_end(queue, start(queue, channel, ECHO_UNARY, unary, request, &options),
               INVALID_ARGUMENT);
}

/* A request with fail_code, field 3, fails with that code, and RESOURCE_EXHAUSTED says when to
 * retry in a status detail. */
static void test_details(TrevrpcQueue *queue, uint64_t channel) {
    static const uint8_t request[] = {0x18, RESOURCE_EXHAUSTED};
    uint64_t call = start(queue, channel, ECHO_UNARY, TREVRPC_METHOD_KIND_UNARY,
                          bytes(request, sizeof request), NULL);
    TrevrpcEvent event = next_kind(queue, TREVRPC_EVENT_KIND_CALL_ENDED, call);
    CHECK(event.code == RESOURCE_EXHAUSTED && is(event.text, "asked to"));
    CHECK(event.details_len == 1);
    CHECK(is(event.details[0].key, "google.rpc.RetryInfo") && event.details[0].value.len > 0);
    trevrpc_event_release(&event);
}

static void test_client_stream(TrevrpcQueue *queue, uint64_t channel) {
    uint64_t call = start(queue, channel, "/trevrpc.interop.v1.Echo/ClientStream",
                          TREVRPC_METHOD_KIND_CLIENT_STREAMING, bytes(NULL, 0), NULL);
    send(queue, call, bytes("one ", 4));
    send(queue, call, bytes("two ", 4));
    send(queue, call, bytes("three", 5));
    CHECK(trevrpc_call_finish(queue, call) == TREVRPC_RESULT_OK);
    CHECK(trevrpc_call_finish(queue, call) == TREVRPC_RESULT_FINISHED);
    CHECK(trevrpc_call_send(queue, call, bytes("four", 4), NULL) == TREVRPC_RESULT_FINISHED);
    TrevrpcEvent event = next_kind(queue, TREVRPC_EVENT_KIND_READABLE, call);
    trevrpc_event_release(&event);
    TrevrpcMessages messages = receive(queue, call);
    CHECK(messages.len == 1 && is(messages.items[0].body, "one two three"));
    trevrpc_messages_release(&messages);
    expect_end(queue, call, 0);
}

/* Takes messages in batches, which say when they arrived. The server waits for whoever polls but does
 * not take any, and goes on once somebody does. */
static void test_server_stream(TrevrpcQueue *queue, uint64_t channel) {
    enum { COUNT = 20000, READ_AHEAD = 128 };
    TrevrpcMetadata count = {text("interop-count"), text("20000")};
    TrevrpcCallOptions options = {0};
    TrevrpcEvent event;
    TrevrpcMessages messages;
    size_t polled = 0, received = 0, batches = 0;
    uint64_t last = 0;

    options.metadata = &count;
    options.metadata_len = 1;
    options.message_timing = 1;
    options.user_data = 9;
    uint64_t call = start(queue, channel, "/trevrpc.interop.v1.Echo/ServerStream",
                          TREVRPC_METHOD_KIND_SERVER_STREAMING, bytes("state", 5), &options);
    CHECK(trevrpc_call_send(queue, call, bytes("no", 2), NULL) == TREVRPC_RESULT_FINISHED);
    event = next_kind(queue, TREVRPC_EVENT_KIND_READABLE, call);
    CHECK(event.user_data == 9);
    trevrpc_event_release(&event);
    /* It says so once. */
    CHECK(trevrpc_queue_poll(queue, &event, 1, 200, &polled) == TREVRPC_RESULT_OK && polled == 0);
    messages = receive(queue, call);
    CHECK(messages.len > 0 && messages.len <= READ_AHEAD);
    for (;;) {
        batches++;
        for (size_t i = 0; i < messages.len; i++) {
            const TrevrpcMessage *message = &messages.items[i];
            CHECK(is(message->body, "state"));
            CHECK(message->last_byte_at != TREVRPC_UNKNOWN && message->last_byte_at >= last);
            CHECK(message->first_byte_at <= message->last_byte_at);
            CHECK(message->wire_size >= 5);
            last = message->last_byte_at;
        }
        received += messages.len;
        trevrpc_messages_release(&messages);
        event = next(queue);
        TrevrpcEventKind kind = event.kind;
        CHECK(kind == TREVRPC_EVENT_KIND_READABLE || (kind == TREVRPC_EVENT_KIND_CALL_ENDED && event.code == 0));
        trevrpc_event_release(&event);
        if (kind == TREVRPC_EVENT_KIND_CALL_ENDED) break;
        messages = receive(queue, call);
    }
    CHECK(received == COUNT);
    CHECK(trevrpc_call_receive(queue, call, &messages) == TREVRPC_RESULT_ENDED);
    CHECK(messages.len == 0);
    printf("server stream: %zu messages in %zu batches\n", received, batches);
}

static void test_stats(TrevrpcQueue *queue, uint64_t channel) {
    TrevrpcStats stats;
    CHECK(trevrpc_channel_stats(queue, channel, NULL) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_channel_stats(queue, 99, &stats) == TREVRPC_RESULT_ENDED);
    CHECK(trevrpc_channel_stats(queue, channel, &stats) == TREVRPC_RESULT_OK);
    CHECK(stats.transport == TREVRPC_TRANSPORT_QUIC);
    CHECK(stats.smoothed_rtt > 0 && stats.smoothed_rtt != TREVRPC_UNKNOWN);
    CHECK(stats.bytes_sent > 0 && stats.bytes_sent != TREVRPC_UNKNOWN);
}

static void test_wire(TrevrpcQueue *queue, uint64_t channel) {
    TrevrpcWire wire;
    CHECK(trevrpc_channel_wire(queue, channel, NULL) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_channel_wire(queue, 99, &wire) == TREVRPC_RESULT_ENDED);
    CHECK(trevrpc_channel_wire(queue, channel, &wire) == TREVRPC_RESULT_OK);
    CHECK(wire.bytes_sent > 0 && wire.bytes_received > 0);
}

/* Who asks for a session before there is one hears once when there is. */
static void test_session_event(TrevrpcQueue *queue, const char *url, TrevrpcBytes roots) {
    enum { ATTEMPTS = 20 };
    TrevrpcChannelOptions options = {0};
    TrevrpcSession *session = NULL;
    TrevrpcResult result = TREVRPC_RESULT_OK;
    options.url = text(url);
    options.server_name = text("localhost");
    options.root_certificates = roots;
    options.transport = TREVRPC_TRANSPORT_QUIC;
    options.user_data = 8;
    /* A new channel has none until the server sent one, unless this thread is held up for so long
     * that it did already. */
    for (int attempt = 0; attempt < ATTEMPTS && result != TREVRPC_RESULT_WOULD_BLOCK; attempt++) {
        uint64_t channel;
        CHECK(trevrpc_channel_connect(queue, &options, &channel) == TREVRPC_RESULT_OK);
        result = trevrpc_channel_session(queue, channel, &session);
        if (result == TREVRPC_RESULT_WOULD_BLOCK) {
            /* Asked twice, it still says so once. */
            TrevrpcResult again = trevrpc_channel_session(queue, channel, &session);
            CHECK(again == TREVRPC_RESULT_WOULD_BLOCK || again == TREVRPC_RESULT_OK);
            if (again == TREVRPC_RESULT_OK) trevrpc_session_free(session);
            int connected = 0, sessions = 0;
            while (!connected || !sessions) {
                TrevrpcEvent event = next(queue);
                CHECK(event.handle == channel && event.user_data == 8);
                connected += event.kind == TREVRPC_EVENT_KIND_CHANNEL_CONNECTED;
                sessions += event.kind == TREVRPC_EVENT_KIND_CHANNEL_SESSION;
                CHECK(connected + sessions > 0);
                trevrpc_event_release(&event);
            }
            CHECK(connected == 1 && sessions == 1);
            /* Another one would be queued by now, and go with the channel. */
            TrevrpcEvent extra;
            size_t count;
            CHECK(trevrpc_queue_poll(queue, &extra, 1, 0, &count) == TREVRPC_RESULT_OK);
            CHECK(count == 0);
            CHECK(trevrpc_channel_session(queue, channel, &session) == TREVRPC_RESULT_OK);
        } else {
            CHECK(result == TREVRPC_RESULT_OK);
        }
        trevrpc_session_free(session);
        CHECK(trevrpc_channel_close(queue, channel) == TREVRPC_RESULT_OK);
        TrevrpcEvent event;
        do {
            event = next(queue);
            CHECK(event.handle == channel && event.kind != TREVRPC_EVENT_KIND_CHANNEL_SESSION);
            trevrpc_event_release(&event);
        } while (event.kind != TREVRPC_EVENT_KIND_CHANNEL_CLOSED);
    }
    CHECK(result == TREVRPC_RESULT_WOULD_BLOCK);
}

/* Another channel can resume the session that one has. */
static void test_session(TrevrpcQueue *queue, uint64_t channel, const char *url,
                         TrevrpcBytes roots) {
    TrevrpcSession *session = NULL;
    CHECK(trevrpc_channel_session(queue, channel, NULL) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_channel_session(queue, 99, &session) == TREVRPC_RESULT_ENDED);
    TrevrpcResult result;
    TrevrpcEvent event;
    while ((result = trevrpc_channel_session(queue, channel, &session)) ==
           TREVRPC_RESULT_WOULD_BLOCK) {
        event = next_kind(queue, TREVRPC_EVENT_KIND_CHANNEL_SESSION, channel);
        trevrpc_event_release(&event);
    }
    CHECK(result == TREVRPC_RESULT_OK && session != NULL);

    TrevrpcChannelOptions options = {0};
    uint8_t buffer[64];
    uint64_t resumed;
    options.url = text(url);
    options.server_name = text("localhost");
    options.root_certificates = roots;
    options.transport = TREVRPC_TRANSPORT_QUIC;
    options.session = session;
    CHECK(trevrpc_channel_connect(queue, &options, &resumed) == TREVRPC_RESULT_OK);
    trevrpc_session_free(session); /* the channel keeps it */
    event = next_kind(queue, TREVRPC_EVENT_KIND_CHANNEL_CONNECTED, resumed);
    trevrpc_event_release(&event);
    uint64_t call = start(queue, resumed, ECHO_UNARY, TREVRPC_METHOD_KIND_UNARY,
                          echo(buffer, "again", 5), NULL);
    expect_response(queue, call, "again");
    CHECK(trevrpc_channel_close(queue, resumed) == TREVRPC_RESULT_OK);
    CHECK(trevrpc_channel_session(queue, resumed, &session) == TREVRPC_RESULT_ENDED);
    event = next_kind(queue, TREVRPC_EVENT_KIND_CHANNEL_CLOSED, resumed);
    trevrpc_event_release(&event);
}

static void test_priority(TrevrpcQueue *queue, uint64_t channel) {
    TrevrpcCallOptions options = {0};
    uint8_t buffer[64];
    TrevrpcMethod *called =
        method(ECHO_BIDI, TREVRPC_METHOD_KIND_BIDIRECTIONAL_STREAMING, TREVRPC_DELIVERY_RELIABLE);
    uint64_t call;

    options.has_priority = 1;
    options.urgency = 8;
    CHECK(trevrpc_call_start(queue, channel, called, bytes(NULL, 0), &options, &call) ==
          TREVRPC_RESULT_INVALID_ARGUMENT);
    options.urgency = 1;
    options.priority_updates = 1;
    CHECK(trevrpc_call_start(queue, channel, called, bytes(NULL, 0), &options, &call) ==
          TREVRPC_RESULT_OK);
    trevrpc_method_free(called);
    CHECK(trevrpc_call_set_priority(queue, call, 8, 0) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_call_set_priority(queue, call, 7, 1) == TREVRPC_RESULT_OK);
    send(queue, call, echo(buffer, "later", 5));
    CHECK(trevrpc_call_finish(queue, call) == TREVRPC_RESULT_OK);
    expect_echo(queue, call, "later");
    expect_end(queue, call, 0);
    CHECK(trevrpc_call_set_priority(queue, call, 7, 1) == TREVRPC_RESULT_ENDED);
}

/* A server that falls behind gets the newest state at once, without the states it missed: it holds
 * the call after the first tick, until the newest tick superseded the others.
 *
 * The held server still takes about 150 ticks, into its queue, its readers and the 100 streams it
 * lets the client open, and the client queues about 50 more. A number of ticks in between leaves
 * some waiting in the client, however the two are scheduled.
 *
 * TICKS must stay above what the held server takes. Nothing checks this: if the server's buffers
 * outgrow it, the test turns flaky instead of failing. If it is more than the two take together,
 * the sends time out. */
static void test_supersede(TrevrpcQueue *queue, uint64_t channel) {
    enum { TICKS = 170, TICK = 2 * 1024 };
    uint64_t call = open_bidi(queue, channel, "/trevrpc.ffi.test.HeldEcho/Bidi",
                              TREVRPC_DELIVERY_DROPPABLE);
    static char message[TICK];
    static uint8_t buffer[TICK + ECHO_OVERHEAD];
    TrevrpcMessageOptions tick = {0};
    TrevrpcResult result;
    uint64_t release;
    int sent = 0, received = 0;
    bool finished = false, newest = false;
    struct timespec start_time;

    memset(message, 'x', sizeof message);
    clock_gettime(CLOCK_MONOTONIC, &start_time);
    while (sent < TICKS) {
        tick.group = (uint64_t)sent + 1;
        TrevrpcBytes request = sent == 0 ? echo(buffer, "ping", 4) : echo(buffer, message, TICK);
        result = trevrpc_call_send(queue, call, request, &tick);
        if (result == TREVRPC_RESULT_OK) {
            /* The first answer tells the client that the server takes messages on streams of their
             * own. */
            if (sent++ == 0) expect_echo(queue, call, "ping");
            continue;
        }
        CHECK(result == TREVRPC_RESULT_WOULD_BLOCK);
        CHECK(!expired(start_time));
        nanosleep(&(struct timespec){0, 1000 * 1000}, NULL);
    }

    tick.group++;
    CHECK(trevrpc_call_supersede(queue, call, tick.group, 256) ==
          TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_call_supersede(queue, call, tick.group, 0) == TREVRPC_RESULT_OK);
    release = start(queue, channel, "/trevrpc.ffi.test.HeldEcho/Release",
                    TREVRPC_METHOD_KIND_UNARY, bytes(NULL, 0), NULL);
    TrevrpcBytes request = echo(buffer, "newest", 6);
    for (int calls = 2; calls > 0;) {
        /* A refused send is tried again when the next event comes, SEND_READY at the latest. */
        if (!finished) {
            result = trevrpc_call_send(queue, call, request, &tick);
            CHECK(result == TREVRPC_RESULT_OK || result == TREVRPC_RESULT_WOULD_BLOCK);
            if (result == TREVRPC_RESULT_OK) {
                CHECK(trevrpc_call_finish(queue, call) == TREVRPC_RESULT_OK);
                finished = true;
            }
        }
        TrevrpcEvent event = next(queue);
        if (event.kind == TREVRPC_EVENT_KIND_CALL_ENDED) {
            CHECK(event.code == 0 && (event.handle == call || event.handle == release));
            calls--;
        } else if (event.kind == TREVRPC_EVENT_KIND_READABLE) {
            TrevrpcMessages messages = receive(queue, call);
            for (size_t i = 0; i < messages.len; i++) {
                received++;
                newest |= echoes(messages.items[i].body, "newest");
            }
            trevrpc_messages_release(&messages);
        } else {
            CHECK(event.kind == TREVRPC_EVENT_KIND_SEND_READY);
        }
        trevrpc_event_release(&event);
    }
    printf("supersede: sent %d messages, of which %d arrived, the newest included\n", sent + 1,
           received + 1);
    CHECK(newest);
    CHECK(received < sent);
    CHECK(trevrpc_call_supersede(queue, call, 0, 0) == TREVRPC_RESULT_ENDED);
}

static void test_bidi(TrevrpcQueue *queue, uint64_t channel) {
    uint64_t call = open_bidi(queue, channel, ECHO_BIDI, TREVRPC_DELIVERY_RELIABLE);
    char message[16];
    uint8_t buffer[64];

    for (int i = 0; i < 200; i++) {
        int len = snprintf(message, sizeof message, "message %d", i);
        send(queue, call, echo(buffer, message, (size_t)len));
        expect_echo(queue, call, message);
    }
    CHECK(trevrpc_call_finish(queue, call) == TREVRPC_RESULT_OK);
    expect_end(queue, call, 0);
}

/* A game loop at about 200 frames a second: each frame sends the player's state and handles
 * whatever arrived, without ever waiting for the network. The frames count once the first state
 * came back, however long the call takes to open. */
static void test_datagrams(TrevrpcQueue *queue, uint64_t channel) {
    enum { FRAMES = 100 };
    uint64_t call = open_bidi(queue, channel, "/trevrpc.interop.v1.UnreliableEcho/Bidi",
                              TREVRPC_DELIVERY_UNRELIABLE);
    int sent = 0, received = 0, frame = 0;
    bool ended = false;
    struct timespec start;

    clock_gettime(CLOCK_MONOTONIC, &start);
    for (; !ended; frame += received > 0) {
        TrevrpcEvent events[16];
        uint8_t buffer[64];
        char state[32];
        size_t count;

        CHECK(!expired(start));
        if (frame < FRAMES) {
            int len = snprintf(state, sizeof state, "player at %d", frame);
            TrevrpcResult result = trevrpc_call_send(queue, call, echo(buffer, state, (size_t)len), NULL);
            CHECK(result == TREVRPC_RESULT_OK || result == TREVRPC_RESULT_WOULD_BLOCK);
            sent += result == TREVRPC_RESULT_OK;
        } else if (frame == FRAMES) {
            CHECK(trevrpc_call_finish(queue, call) == TREVRPC_RESULT_OK);
        }
        CHECK(trevrpc_queue_poll(queue, events, 16, 0, &count) == TREVRPC_RESULT_OK);
        for (size_t i = 0; i < count; i++) {
            CHECK(events[i].handle == call);
            if (events[i].kind == TREVRPC_EVENT_KIND_READABLE) {
                TrevrpcMessages messages = receive(queue, call);
                received += (int)messages.len;
                trevrpc_messages_release(&messages);
            }
            if (events[i].kind == TREVRPC_EVENT_KIND_CALL_ENDED) {
                CHECK(events[i].code == 0);
                ended = true;
            }
            trevrpc_event_release(&events[i]);
        }
        nanosleep(&(struct timespec){0, 5 * 1000 * 1000}, NULL);
    }
    printf("datagrams: sent %d states, received %d\n", sent, received);
    CHECK(received > 0 && received <= sent);
}

/* Sends large messages without receiving any until the call refuses one, and then reads every echo. */
static void test_backpressure(TrevrpcQueue *queue, uint64_t channel) {
    uint64_t call = open_bidi(queue, channel, ECHO_BIDI, TREVRPC_DELIVERY_RELIABLE);
    static char message[LARGE];
    static uint8_t buffer[LARGE + ECHO_OVERHEAD];
    TrevrpcBytes request = echo(buffer, message, LARGE);
    TrevrpcResult result = TREVRPC_RESULT_OK;
    int sent = 1, received = 0;
    bool finished = false;
    const uint8_t *body;

    send(queue, call, request);
    /* A refusal only counts once the call stays refused. */
    for (int attempts = 0; attempts < 100 && sent < 100000;) {
        result = trevrpc_call_send(queue, call, request, NULL);
        if (result == TREVRPC_RESULT_OK) {
            sent++;
            attempts = 0;
            continue;
        }
        CHECK(result == TREVRPC_RESULT_WOULD_BLOCK);
        attempts++;
        nanosleep(&(struct timespec){0, 1000 * 1000}, NULL);
    }
    CHECK(result == TREVRPC_RESULT_WOULD_BLOCK);
    while (received < sent || !finished) {
        TrevrpcEvent event = next(queue);
        if (event.kind == TREVRPC_EVENT_KIND_SEND_READY) {
            if (!finished) {
                CHECK(trevrpc_call_finish(queue, call) == TREVRPC_RESULT_OK);
                CHECK(trevrpc_call_send(queue, call, request, NULL) == TREVRPC_RESULT_FINISHED);
                finished = true;
            }
        } else {
            CHECK(event.kind == TREVRPC_EVENT_KIND_READABLE);
            TrevrpcMessages messages = receive(queue, call);
            for (size_t i = 0; i < messages.len; i++)
                CHECK(echoed(messages.items[i].body, &body) == LARGE);
            /* At most 1 MiB and what is left of a message. */
            CHECK(messages.len <= 1024 * 1024 / LARGE + 1);
            received += (int)messages.len;
            trevrpc_messages_release(&messages);
        }
        trevrpc_event_release(&event);
    }
    printf("backpressure: refused after %d messages, and echoed them all\n", sent);
    expect_end(queue, call, 0);
}

/* What an event loop waits for. */
typedef struct Signal {
    pthread_mutex_t mutex;
    pthread_cond_t changed;
    int wakes, seen;
} Signal;

static void wake(void *context) {
    Signal *signal = context;
    pthread_mutex_lock(&signal->mutex);
    signal->wakes++;
    pthread_cond_signal(&signal->changed);
    pthread_mutex_unlock(&signal->mutex);
}

/* Waits for a wake since the last one that this returned for. */
static void wait_wake(Signal *signal) {
    struct timespec deadline;
    clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec += WAIT_MS / 1000;
    pthread_mutex_lock(&signal->mutex);
    while (signal->wakes == signal->seen)
        CHECK(pthread_cond_timedwait(&signal->changed, &signal->mutex, &deadline) == 0);
    signal->seen = signal->wakes;
    pthread_mutex_unlock(&signal->mutex);
}

static int wakes(Signal *signal) {
    pthread_mutex_lock(&signal->mutex);
    int count = signal->wakes;
    pthread_mutex_unlock(&signal->mutex);
    return count;
}

/* An event loop that polls only once woken, and never waits in a poll, misses no event. */
static void test_wake(TrevrpcQueue *queue, uint64_t channel) {
    enum { CALLS = 500 };
    Signal signal = {PTHREAD_MUTEX_INITIALIZER, PTHREAD_COND_INITIALIZER, 0, 0};
    Signal late = {PTHREAD_MUTEX_INITIALIZER, PTHREAD_COND_INITIALIZER, 0, 0};
    TrevrpcEvent events[3];
    uint8_t buffer[64];
    TrevrpcBytes request = echo(buffer, "wake", 4);
    uint32_t kind = TREVRPC_METHOD_KIND_UNARY;
    size_t count;
    int ended = 0;

    CHECK(trevrpc_queue_set_wake(NULL, wake, &signal) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_queue_set_wake(queue, wake, &signal) == TREVRPC_RESULT_OK);
    CHECK(wakes(&signal) == 0);
    for (int i = 0; i < CALLS; i++) start(queue, channel, ECHO_UNARY, kind, request, NULL);
    while (ended < CALLS) {
        wait_wake(&signal);
        do {
            CHECK(trevrpc_queue_poll(queue, events, 3, 0, &count) == TREVRPC_RESULT_OK);
            for (size_t i = 0; i < count; i++) {
                CHECK(events[i].kind == TREVRPC_EVENT_KIND_CALL_ENDED && events[i].code == 0);
                ended++;
                trevrpc_event_release(&events[i]);
            }
        } while (count == 3);
    }
    printf("wake: %d wakes for %d calls\n", wakes(&signal), CALLS);

    /* An event that is queued already wakes at once, and only whoever was set last. */
    signal.seen = wakes(&signal);
    uint64_t call = start(queue, channel, ECHO_UNARY, kind, request, NULL);
    int before;
    for (;;) {
        wait_wake(&signal);
        CHECK(trevrpc_queue_set_wake(queue, NULL, NULL) == TREVRPC_RESULT_OK);
        before = wakes(&signal);
        CHECK(trevrpc_queue_set_wake(queue, wake, &late) == TREVRPC_RESULT_OK);
        if (wakes(&late) > 0) break;
        /* The wake was a late one of the calls above, whose events were polled already. */
        signal.seen = before;
        CHECK(trevrpc_queue_set_wake(queue, wake, &signal) == TREVRPC_RESULT_OK);
    }
    expect_response(queue, call, "wake");
    CHECK(wakes(&signal) == before);
    CHECK(trevrpc_queue_set_wake(queue, NULL, NULL) == TREVRPC_RESULT_OK);
}

static void test_cancel(TrevrpcQueue *queue, uint64_t channel) {
    uint64_t call = open_bidi(queue, channel, ECHO_BIDI, TREVRPC_DELIVERY_RELIABLE);
    TrevrpcMetadata many = {text("interop-count"), text("100000")};
    TrevrpcCallOptions options = {0};
    TrevrpcEvent event;
    uint8_t buffer[64];
    TrevrpcBytes request = echo(buffer, "ping", 4);

    send(queue, call, request);
    expect_echo(queue, call, "ping");
    CHECK(trevrpc_call_cancel(queue, call) == TREVRPC_RESULT_OK);
    expect_end(queue, call, CANCELLED);
    CHECK(trevrpc_call_send(queue, call, request, NULL) == TREVRPC_RESULT_ENDED);

    /* Cancelled before it could open. */
    call = open_bidi(queue, channel, ECHO_BIDI, TREVRPC_DELIVERY_RELIABLE);
    CHECK(trevrpc_call_cancel(queue, call) == TREVRPC_RESULT_OK);
    expect_end(queue, call, CANCELLED);

    call = start(queue, channel, ECHO_UNARY, TREVRPC_METHOD_KIND_UNARY, request, NULL);
    CHECK(trevrpc_call_cancel(queue, call) == TREVRPC_RESULT_OK);
    /* Unless it was answered first. */
    event = next_kind(queue, TREVRPC_EVENT_KIND_CALL_ENDED, call);
    CHECK(event.code == CANCELLED || event.code == 0);
    trevrpc_event_release(&event);

    /* A call that has messages for the application, and is cancelled instead of received from. */
    options.metadata = &many;
    options.metadata_len = 1;
    call = start(queue, channel, "/trevrpc.interop.v1.Echo/ServerStream",
                 TREVRPC_METHOD_KIND_SERVER_STREAMING, request, &options);
    event = next_kind(queue, TREVRPC_EVENT_KIND_READABLE, call);
    trevrpc_event_release(&event);
    CHECK(trevrpc_call_cancel(queue, call) == TREVRPC_RESULT_OK);
    expect_end(queue, call, CANCELLED);

    /* One that ended with messages that nobody took. */
    many.value = text("3");
    call = start(queue, channel, "/trevrpc.interop.v1.Echo/ServerStream",
                 TREVRPC_METHOD_KIND_SERVER_STREAMING, request, &options);
    event = next_kind(queue, TREVRPC_EVENT_KIND_READABLE, call);
    trevrpc_event_release(&event);
    nanosleep(&(struct timespec){0, 100 * 1000 * 1000}, NULL);
    CHECK(trevrpc_call_cancel(queue, call) == TREVRPC_RESULT_OK);
    TrevrpcMessages dropped = receive(queue, call);
    CHECK(dropped.len == 0);
    trevrpc_messages_release(&dropped);
    event = next_kind(queue, TREVRPC_EVENT_KIND_CALL_ENDED, call);
    trevrpc_event_release(&event);

    options.metadata_len = 0;
    options.timeout_ms = 50;
    call = start(queue, channel, ECHO_BIDI, TREVRPC_METHOD_KIND_BIDIRECTIONAL_STREAMING,
                 bytes(NULL, 0), &options);
    expect_end(queue, call, DEADLINE_EXCEEDED);
}

enum { THREADS = 4, THREAD_CALLS = 200 };

typedef struct Caller {
    TrevrpcQueue *queue;
    uint64_t channel;
    uint64_t first; /* user_data of its first call */
} Caller;

/* Opens calls and ends each one differently, while another thread polls their events. */
static void *run_caller(void *argument) {
    const Caller *caller = argument;
    uint8_t buffer[64];
    TrevrpcBytes request = echo(buffer, "race", 4);

    for (uint64_t i = 0; i < THREAD_CALLS; i++) {
        TrevrpcCallOptions options = {0};
        options.user_data = caller->first + i;
        uint64_t call = start(caller->queue, caller->channel, ECHO_BIDI,
                              TREVRPC_METHOD_KIND_BIDIRECTIONAL_STREAMING, bytes(NULL, 0),
                              &options);
        for (uint64_t message = 0; message < i % 5; message++)
            trevrpc_call_send(caller->queue, call, request, NULL);
        if (i % 2 == 0) CHECK(trevrpc_call_finish(caller->queue, call) == TREVRPC_RESULT_OK);
        /* May find the call ended already. */
        if (i % 3 != 0 || i % 2 != 0) trevrpc_call_cancel(caller->queue, call);
    }
    return NULL;
}

typedef struct Canceller {
    TrevrpcQueue *queue;
    uint64_t call;
    long delay; /* in nanoseconds */
} Canceller;

static void *run_canceller(void *argument) {
    const Canceller *canceller = argument;
    nanosleep(&(struct timespec){0, canceller->delay}, NULL);
    /* May find the call ended already. */
    trevrpc_call_cancel(canceller->queue, canceller->call);
    return NULL;
}

/* A call that another thread cancels ends, though nobody receives what it said it has, however the
 * cancel races with the poll that says so. */
static void test_cancel_races(TrevrpcQueue *queue, uint64_t channel) {
    for (int i = 0; i < 1000; i++) {
        Canceller canceller = {queue, 0, (long)(i % 50) * 20 * 1000};
        canceller.call = start(queue, channel, "/trevrpc.interop.v1.Echo/ServerStream",
                               TREVRPC_METHOD_KIND_SERVER_STREAMING, bytes("race", 4), NULL);
        pthread_t thread;
        CHECK(pthread_create(&thread, NULL, run_canceller, &canceller) == 0);
        TrevrpcEventKind kind;
        do {
            TrevrpcEvent event = next(queue);
            CHECK(event.handle == canceller.call);
            kind = event.kind;
            trevrpc_event_release(&event);
        } while (kind != TREVRPC_EVENT_KIND_CALL_ENDED);
        CHECK(pthread_join(thread, NULL) == 0);
    }
}

/* Every call gets one CALL_ENDED, and nothing after it, however its end races with its sends. */
static void test_threads(TrevrpcQueue *queue, uint64_t channel) {
    static bool ended[THREADS * THREAD_CALLS];
    pthread_t threads[THREADS];
    Caller callers[THREADS];
    int remaining = THREADS * THREAD_CALLS, succeeded = 0;

    for (uint64_t i = 0; i < THREADS; i++) {
        callers[i] = (Caller){queue, channel, i * THREAD_CALLS};
        CHECK(pthread_create(&threads[i], NULL, run_caller, &callers[i]) == 0);
    }
    while (remaining > 0) {
        TrevrpcEvent event = next(queue);
        CHECK(!ended[event.user_data]);
        if (event.kind == TREVRPC_EVENT_KIND_CALL_ENDED) {
            if (event.code != 0 && event.code != CANCELLED)
                fprintf(stderr, "call %llu ended with code %u: %.*s\n",
                        (unsigned long long)event.user_data, event.code, (int)event.text.len,
                        event.text.data ? (const char *)event.text.data : "");
            CHECK(event.code == 0 || event.code == CANCELLED);
            succeeded += event.code == 0;
            ended[event.user_data] = true;
            remaining--;
        } else if (event.kind == TREVRPC_EVENT_KIND_READABLE) {
            TrevrpcMessages messages;
            /* The other thread may have cancelled it. */
            trevrpc_call_receive(queue, event.handle, &messages);
            trevrpc_messages_release(&messages);
        }
        trevrpc_event_release(&event);
    }
    for (int i = 0; i < THREADS; i++) CHECK(pthread_join(threads[i], NULL) == 0);

    TrevrpcEvent event;
    size_t count;
    CHECK(trevrpc_queue_poll(queue, &event, 1, 50, &count) == TREVRPC_RESULT_OK);
    CHECK(count == 0);
    /* At least those that nothing cancelled. */
    CHECK(succeeded >= THREADS * (THREAD_CALLS / 6));
    printf("threads: %d of %d calls succeeded\n", succeeded, THREADS * THREAD_CALLS);
}

/* Two queues of a runtime each have channels, calls and events of their own, and freeing one leaves
 * the other alone. */
static void test_queues(TrevrpcRuntime *runtime, const char *url, TrevrpcBytes roots) {
    TrevrpcQueue *one = trevrpc_queue_new(runtime), *two = trevrpc_queue_new(runtime);
    CHECK(one != NULL && two != NULL);
    uint64_t first = connect(one, url, roots, TREVRPC_CONGESTION_CONTROL_CUBIC);
    uint64_t second = connect(two, url, roots, TREVRPC_CONGESTION_CONTROL_CUBIC);
    uint8_t buffer[64];
    TrevrpcBytes request = echo(buffer, "queue", 5);

    uint64_t a = start(one, first, ECHO_UNARY, TREVRPC_METHOD_KIND_UNARY, request, NULL);
    uint64_t b = start(two, second, ECHO_UNARY, TREVRPC_METHOD_KIND_UNARY, request, NULL);
    expect_response(two, b, "queue");
    expect_response(one, a, "queue");
    open_bidi(one, first, ECHO_BIDI, TREVRPC_DELIVERY_RELIABLE);
    trevrpc_queue_free(one);
    test_unary(two, second);
    trevrpc_queue_free(two);
    trevrpc_queue_free(NULL);
}

/* The runtime's threads block the signals of the process, which are for the application's own: SIGPIPE,
 * which writing to a TCP connection that a server closed raises, and which ends a process like this one,
 * that does not ignore it, and those that somebody sends. */
static void test_signals(void) {
    DIR *tasks = opendir("/proc/self/task");
    struct dirent *task;
    int blocking = 0;
    CHECK(tasks != NULL);
    while ((task = readdir(tasks)) != NULL) {
        char path[300], line[256];
        bool ours = false;
        unsigned long long blocked = 0;
        snprintf(path, sizeof path, "/proc/self/task/%s/status", task->d_name);
        FILE *status = fopen(path, "r");
        if (status == NULL) continue;
        while (fgets(line, sizeof line, status) != NULL) {
            if (strcmp(line, "Name:\ttrevrpc\n") == 0) ours = true;
            if (strncmp(line, "SigBlk:", 7) == 0) blocked = strtoull(line + 7, NULL, 16);
        }
        fclose(status);
        if (!ours) continue;
        CHECK(blocked >> (SIGPIPE - 1) & 1);
        CHECK(blocked >> (SIGTERM - 1) & 1);
        CHECK(blocked >> (SIGCHLD - 1) & 1);
        CHECK(!(blocked >> (SIGSEGV - 1) & 1));
        blocking++;
    }
    closedir(tasks);
    CHECK(blocking > 0);
}

static TrevrpcRuntime *last;
static TrevrpcQueue *last_queue;

static void free_last(void) {
    trevrpc_queue_free(last_queue);
    trevrpc_runtime_free(last);
}

/* A queue with a channel and a call, and its runtime, can be freed as the process exits, when this
 * thread's own data is gone already. */
static void test_exit(const char *url, TrevrpcBytes roots) {
    last = trevrpc_runtime_new(0);
    last_queue = trevrpc_queue_new(last);
    CHECK(last != NULL && last_queue != NULL);
    uint64_t channel = connect(last_queue, url, roots, TREVRPC_CONGESTION_CONTROL_CUBIC);
    open_bidi(last_queue, channel, ECHO_BIDI, TREVRPC_DELIVERY_RELIABLE);
    CHECK(atexit(free_last) == 0);
}

int main(int argc, char **argv) {
    static char pem[16384];
    uint8_t buffer[64];

    CHECK(argc == 3);
    FILE *file = fopen(argv[2], "rb");
    CHECK(file != NULL);
    TrevrpcBytes roots = bytes(pem, fread(pem, 1, sizeof pem, file));
    fclose(file);

    TrevrpcRuntime *runtime = trevrpc_runtime_new(1);
    CHECK(runtime != NULL);
    TrevrpcQueue *queue = trevrpc_queue_new(runtime);
    CHECK(queue != NULL);
    test_arguments(queue);
    uint64_t channel = connect(queue, argv[1], roots, TREVRPC_CONGESTION_CONTROL_CUBIC);
    test_signals();
    test_unary(queue, channel);
    test_metadata(queue, channel);
    test_details(queue, channel);
    test_client_stream(queue, channel);
    test_server_stream(queue, channel);
    test_stats(queue, channel);
    test_wire(queue, channel);
    test_session_event(queue, argv[1], roots);
    test_session(queue, channel, argv[1], roots);
    test_priority(queue, channel);
    test_bidi(queue, channel);
    test_datagrams(queue, channel);
    test_backpressure(queue, channel);
    test_wake(queue, channel);
    test_supersede(queue, channel);
    test_cancel(queue, channel);
    test_cancel_races(queue, channel);
    test_threads(queue, channel);
    test_queues(runtime, argv[1], roots);

    /* A game engine reloads its code in the middle of a call: the old runtime goes away with
     * everything in it but what the application holds, and a new one starts over. */
    uint64_t call = open_bidi(queue, channel, ECHO_BIDI, TREVRPC_DELIVERY_RELIABLE);
    send(queue, call, echo(buffer, "held", 4));
    TrevrpcEvent event = next_kind(queue, TREVRPC_EVENT_KIND_READABLE, call);
    trevrpc_event_release(&event);
    TrevrpcMessages held = receive(queue, call);
    trevrpc_queue_free(queue);
    trevrpc_runtime_free(runtime);
    CHECK(held.len == 1 && echoes(held.items[0].body, "held"));
    trevrpc_messages_release(&held);

    /* The new one trusts nobody but the server, and sends with BBRv3. */
    runtime = trevrpc_runtime_new(0);
    CHECK(runtime != NULL);
    queue = trevrpc_queue_new(runtime);
    CHECK(queue != NULL);
    TrevrpcChannelOptions options = {0};
    options.url = text(argv[1]);
    options.server_name = text("localhost");
    options.root_certificates = roots;
    options.only_root_certificates = 1;
    options.congestion_control = TREVRPC_CONGESTION_CONTROL_BBR3;
    CHECK(trevrpc_channel_connect(queue, &options, &channel) == TREVRPC_RESULT_OK);
    event = next_kind(queue, TREVRPC_EVENT_KIND_CHANNEL_CONNECTED, channel);
    trevrpc_event_release(&event);
    test_unary(queue, channel);
    CHECK(trevrpc_channel_close(queue, channel) == TREVRPC_RESULT_OK);
    event = next_kind(queue, TREVRPC_EVENT_KIND_CHANNEL_CLOSED, channel);
    CHECK(event.code == 0);
    trevrpc_event_release(&event);
    CHECK(trevrpc_channel_close(queue, channel) == TREVRPC_RESULT_ENDED);

    /* Roots without a certificate in them trust nobody, which is said right away. */
    TrevrpcChannelOptions rootless = options;
    for (int only = 0; only < 2; only++) {
        rootless.root_certificates = only ? bytes(NULL, 0) : text("not PEM");
        rootless.only_root_certificates = (uint32_t)only;
        CHECK(trevrpc_channel_connect(queue, &rootless, &channel) == TREVRPC_RESULT_OK);
        event = next_kind(queue, TREVRPC_EVENT_KIND_CHANNEL_CLOSED, channel);
        CHECK(event.code == INVALID_ARGUMENT);
        trevrpc_event_release(&event);
    }

    /* Freed in the wrong order, the queue's channels end, and what it starts ends at once. */
    channel = connect(queue, argv[1], roots, TREVRPC_CONGESTION_CONTROL_CUBIC);
    trevrpc_runtime_free(runtime);
    call = start(queue, channel, ECHO_UNARY, TREVRPC_METHOD_KIND_UNARY, bytes(NULL, 0), NULL);
    event = next_kind(queue, TREVRPC_EVENT_KIND_CHANNEL_CLOSED, channel);
    trevrpc_event_release(&event);
    event = next_kind(queue, TREVRPC_EVENT_KIND_CALL_ENDED, call);
    CHECK(event.code != 0);
    trevrpc_event_release(&event);
    CHECK(trevrpc_channel_connect(queue, &options, &channel) == TREVRPC_RESULT_OK);
    event = next_kind(queue, TREVRPC_EVENT_KIND_CHANNEL_CLOSED, channel);
    trevrpc_event_release(&event);
    trevrpc_queue_free(queue);
    trevrpc_runtime_free(NULL);
    test_exit(argv[1], roots);
    printf("ok\n");
    return 0;
}
