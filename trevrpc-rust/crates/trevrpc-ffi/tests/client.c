/* Drives the C ABI against an Echo server (interop/proto/interop.proto and unreliable.proto), as a
 * game would: everything happens on this thread, which polls for events.
 *
 * usage: client URL ROOTS.pem */

#include <pthread.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "trevrpc.h"

#define CHECK(condition)                                                                 \
    do {                                                                                 \
        if (!(condition)) {                                                              \
            fprintf(stderr, "%s:%d: failed: %s\n", __FILE__, __LINE__, #condition);      \
            exit(1);                                                                     \
        }                                                                                \
    } while (0)

enum {
    CANCELLED = 1,
    INVALID_ARGUMENT = 3,
    DEADLINE_EXCEEDED = 4,
    RESOURCE_EXHAUSTED = 8,
    UNIMPLEMENTED = 12
};
enum { WAIT_MS = 10000, LARGE = 16 * 1024, ECHO_OVERHEAD = 6 };

static TrevrpcBytes bytes(const void *data, size_t len) {
    TrevrpcBytes result = {data, len};
    return result;
}

static TrevrpcBytes text(const char *value) { return bytes(value, strlen(value)); }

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
static size_t echoed(const TrevrpcEvent *event, const uint8_t **message) {
    CHECK(event->len >= 2 && event->data[0] == 0x0a);
    size_t len = 0, at = 1;
    for (int shift = 0;; shift += 7) {
        CHECK(at < event->len);
        len |= (size_t)(event->data[at] & 0x7f) << shift;
        if (!(event->data[at++] & 0x80)) break;
    }
    CHECK(at + len <= event->len);
    *message = event->data + at;
    return len;
}

/* Takes the next event, which must come. */
static TrevrpcEvent next(TrevrpcRuntime *runtime) {
    TrevrpcEvent event;
    size_t count = 0;
    CHECK(trevrpc_runtime_poll(runtime, &event, 1, WAIT_MS, &count) == TREVRPC_RESULT_OK);
    CHECK(count == 1);
    return event;
}

/* Whether 10 seconds passed since `start`. */
static bool expired(struct timespec start) {
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    return now.tv_sec - start.tv_sec > WAIT_MS / 1000;
}

static void expect_end(TrevrpcRuntime *runtime, uint64_t call, uint32_t code) {
    TrevrpcEvent event = next(runtime);
    if (event.kind != TREVRPC_EVENT_KIND_CALL_ENDED || event.code != code)
        fprintf(stderr, "event %d, code %u: %.*s\n", (int)event.kind, event.code, (int)event.len,
                event.data ? (const char *)event.data : "");
    CHECK(event.kind == TREVRPC_EVENT_KIND_CALL_ENDED);
    CHECK(event.handle == call);
    CHECK(event.code == code);
    trevrpc_event_release(&event);
    /* The handle is gone, and using it is harmless. */
    CHECK(trevrpc_call_cancel(runtime, call) == TREVRPC_RESULT_ENDED);
}

static void expect_echo(TrevrpcRuntime *runtime, uint64_t call, const char *expected) {
    TrevrpcEvent event = next(runtime);
    const uint8_t *message;
    CHECK(event.kind == TREVRPC_EVENT_KIND_MESSAGE);
    CHECK(event.handle == call);
    CHECK(echoed(&event, &message) == strlen(expected));
    CHECK(memcmp(message, expected, strlen(expected)) == 0);
    trevrpc_event_release(&event);
    trevrpc_event_release(&event); /* does nothing */
    CHECK(event.data == NULL);
}

static uint64_t connect(TrevrpcRuntime *runtime, const char *url, TrevrpcBytes roots,
                        uint32_t congestion_control) {
    TrevrpcChannelOptions options = {0};
    uint64_t channel = 0;
    options.url = text(url);
    options.server_name = text("localhost");
    options.root_certificates = roots;
    options.quic_only = 1;
    options.congestion_control = congestion_control;
    options.user_data = 7;
    CHECK(trevrpc_channel_connect(runtime, &options, &channel) == TREVRPC_RESULT_OK);
    TrevrpcEvent event = next(runtime);
    if (event.kind != TREVRPC_EVENT_KIND_CHANNEL_CONNECTED)
        fprintf(stderr, "code %u: %.*s\n", event.code, (int)event.len, (const char *)event.data);
    CHECK(event.kind == TREVRPC_EVENT_KIND_CHANNEL_CONNECTED);
    CHECK(event.handle == channel && event.user_data == 7);
    trevrpc_event_release(&event);
    return channel;
}

static uint64_t open_bidi(TrevrpcRuntime *runtime, uint64_t channel, const char *method,
                          uint32_t delivery) {
    TrevrpcCallOptions options = {0};
    uint64_t call = 0;
    options.method = text(method);
    options.request_delivery = delivery;
    options.response_delivery = delivery;
    CHECK(trevrpc_call_bidi(runtime, channel, &options, &call) == TREVRPC_RESULT_OK);
    return call;
}

#define ECHO_BIDI "/trevrpc.interop.v1.Echo/Bidi"

static void test_arguments(TrevrpcRuntime *runtime) {
    TrevrpcChannelOptions options = {0};
    TrevrpcCallOptions call_options = {0};
    TrevrpcEvent event;
    uint64_t channel, call;
    size_t count = 1;

    CHECK(trevrpc_abi_version() == TREVRPC_ABI_VERSION);
    CHECK(trevrpc_runtime_poll(runtime, &event, 1, 0, &count) == TREVRPC_RESULT_OK && count == 0);
    CHECK(trevrpc_runtime_poll(NULL, &event, 1, 0, &count) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_channel_connect(runtime, NULL, &channel) == TREVRPC_RESULT_INVALID_ARGUMENT);
    options.url = text("\xff");
    CHECK(trevrpc_channel_connect(runtime, &options, &channel) == TREVRPC_RESULT_INVALID_ARGUMENT);
    options.url = text("https://localhost");
    options.congestion_control = 2;
    CHECK(trevrpc_channel_connect(runtime, &options, &channel) == TREVRPC_RESULT_INVALID_ARGUMENT);
    options.congestion_control = TREVRPC_CONGESTION_CONTROL_CUBIC;
    call_options.method = text(ECHO_BIDI);
    CHECK(trevrpc_call_bidi(runtime, 99, &call_options, &call) == TREVRPC_RESULT_ENDED);

    /* What only the connection attempt finds out comes with its event. */
    options.url = text("http://localhost");
    CHECK(trevrpc_channel_connect(runtime, &options, &channel) == TREVRPC_RESULT_OK);
    event = next(runtime);
    CHECK(event.kind == TREVRPC_EVENT_KIND_CHANNEL_CLOSED && event.handle == channel);
    CHECK(event.code == INVALID_ARGUMENT && event.len > 0);
    trevrpc_event_release(&event);
}

static void test_unary(TrevrpcRuntime *runtime, uint64_t channel) {
    TrevrpcCallOptions options = {0};
    uint8_t buffer[64];
    uint64_t call;

    options.method = text("/trevrpc.interop.v1.Echo/Unary");
    CHECK(trevrpc_call_unary(runtime, channel, &options, echo(buffer, "hello", 5), &call) ==
          TREVRPC_RESULT_OK);
    memset(buffer, 0, sizeof buffer); /* the request was copied */
    expect_echo(runtime, call, "hello");
    expect_end(runtime, call, 0);

    options.method = text("/trevrpc.interop.v1.Echo/Missing");
    CHECK(trevrpc_call_unary(runtime, channel, &options, bytes(NULL, 0), &call) ==
          TREVRPC_RESULT_OK);
    expect_end(runtime, call, UNIMPLEMENTED);
}

/* Whether `value` is the text `expected`. */
static bool is(TrevrpcBytes value, const char *expected) {
    return value.len == strlen(expected) && memcmp(value.data, expected, value.len) == 0;
}

/* Takes the response headers, the echo and the end of a call whose metadata has `interop-header`,
 * which the server answers with a header and a trailer. */
static void expect_header(TrevrpcRuntime *runtime, uint64_t call, const char *expected) {
    TrevrpcBytes key, value;
    TrevrpcEvent event = next(runtime);
    CHECK(event.kind == TREVRPC_EVENT_KIND_HEADERS && event.handle == call);
    CHECK(event.metadata_len == 1);
    CHECK(trevrpc_event_metadata(&event, 0, &key, &value) == TREVRPC_RESULT_OK);
    CHECK(is(key, "interop-header") && is(value, expected));
    CHECK(trevrpc_event_metadata(&event, 1, &key, &value) == TREVRPC_RESULT_INVALID_ARGUMENT);
    trevrpc_event_release(&event);
    CHECK(trevrpc_event_metadata(&event, 0, &key, &value) == TREVRPC_RESULT_INVALID_ARGUMENT);

    expect_echo(runtime, call, "hello");

    event = next(runtime);
    CHECK(event.kind == TREVRPC_EVENT_KIND_CALL_ENDED && event.code == 0);
    CHECK(event.metadata_len == 1);
    CHECK(trevrpc_event_metadata(&event, 0, &key, &value) == TREVRPC_RESULT_OK);
    CHECK(is(key, "interop-trailer") && is(value, expected));
    trevrpc_event_release(&event);
}

static void test_metadata(TrevrpcRuntime *runtime, uint64_t channel) {
    TrevrpcMetadata metadata = {text("Interop-Header"), text("call")};
    TrevrpcCallOptions options = {0};
    uint8_t buffer[64];
    TrevrpcBytes request = echo(buffer, "hello", 5);
    uint64_t call;

    options.method = text("/trevrpc.interop.v1.Echo/Unary");
    options.metadata = &metadata;
    options.metadata_len = 1;
    CHECK(trevrpc_call_unary(runtime, channel, &options, request, &call) == TREVRPC_RESULT_OK);
    expect_header(runtime, call, "call");

    options.method = text(ECHO_BIDI);
    CHECK(trevrpc_call_bidi(runtime, channel, &options, &call) == TREVRPC_RESULT_OK);
    CHECK(trevrpc_call_send(runtime, call, request, NULL) == TREVRPC_RESULT_OK);
    CHECK(trevrpc_call_finish(runtime, call) == TREVRPC_RESULT_OK);
    expect_header(runtime, call, "call");

    /* The channel's metadata joins every call, and the call's own wins. */
    metadata.value = text("channel");
    CHECK(trevrpc_channel_set_metadata(runtime, channel, &metadata, 1) == TREVRPC_RESULT_OK);
    options.method = text("/trevrpc.interop.v1.Echo/Unary");
    options.metadata_len = 0;
    CHECK(trevrpc_call_unary(runtime, channel, &options, request, &call) == TREVRPC_RESULT_OK);
    expect_header(runtime, call, "channel");
    metadata.value = text("call");
    options.metadata_len = 1;
    CHECK(trevrpc_call_unary(runtime, channel, &options, request, &call) == TREVRPC_RESULT_OK);
    expect_header(runtime, call, "call");
    CHECK(trevrpc_channel_set_metadata(runtime, channel, NULL, 0) == TREVRPC_RESULT_OK);

    metadata.key = text("trevrpc-reserved");
    CHECK(trevrpc_channel_set_metadata(runtime, channel, &metadata, 1) ==
          TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_call_unary(runtime, channel, &options, request, &call) == TREVRPC_RESULT_OK);
    expect_end(runtime, call, INVALID_ARGUMENT);
}

/* A request with fail_code, field 3, fails with that code, and RESOURCE_EXHAUSTED says when to
 * retry in a status detail. */
static void test_details(TrevrpcRuntime *runtime, uint64_t channel) {
    static const uint8_t request[] = {0x18, RESOURCE_EXHAUSTED};
    TrevrpcCallOptions options = {0};
    TrevrpcBytes type_name, value;
    uint64_t call;

    options.method = text("/trevrpc.interop.v1.Echo/Unary");
    CHECK(trevrpc_call_unary(runtime, channel, &options, bytes(request, sizeof request), &call) ==
          TREVRPC_RESULT_OK);
    TrevrpcEvent event = next(runtime);
    CHECK(event.kind == TREVRPC_EVENT_KIND_CALL_ENDED && event.code == RESOURCE_EXHAUSTED);
    CHECK(event.details_len == 1);
    CHECK(trevrpc_event_detail(&event, 0, &type_name, &value) == TREVRPC_RESULT_OK);
    CHECK(is(type_name, "google.rpc.RetryInfo") && value.len > 0);
    CHECK(trevrpc_event_detail(&event, 1, &type_name, &value) == TREVRPC_RESULT_INVALID_ARGUMENT);
    trevrpc_event_release(&event);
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
static void test_supersede(TrevrpcRuntime *runtime, uint64_t channel) {
    enum { TICKS = 170, TICK = 2 * 1024 };
    uint64_t call = open_bidi(runtime, channel, "/trevrpc.ffi.test.HeldEcho/Bidi",
                              TREVRPC_DELIVERY_DROPPABLE);
    static char message[TICK];
    static uint8_t buffer[TICK + ECHO_OVERHEAD];
    TrevrpcMessageOptions tick = {0};
    TrevrpcCallOptions options = {0};
    TrevrpcResult result;
    uint64_t release;
    int sent = 1, received = 0;
    bool finished = false, newest = false;
    struct timespec start;

    /* The first answer tells the client that the server takes messages on streams of their own. */
    tick.group = 1;
    CHECK(trevrpc_call_send(runtime, call, echo(buffer, "ping", 4), &tick) == TREVRPC_RESULT_OK);
    expect_echo(runtime, call, "ping");

    memset(message, 'x', sizeof message);
    TrevrpcBytes request = echo(buffer, message, TICK);
    clock_gettime(CLOCK_MONOTONIC, &start);
    while (sent < TICKS) {
        tick.group++;
        result = trevrpc_call_send(runtime, call, request, &tick);
        if (result == TREVRPC_RESULT_OK) {
            sent++;
            continue;
        }
        CHECK(result == TREVRPC_RESULT_WOULD_BLOCK);
        CHECK(!expired(start));
        nanosleep(&(struct timespec){0, 1000 * 1000}, NULL);
    }

    tick.group++;
    CHECK(trevrpc_call_supersede(runtime, call, tick.group, 256) ==
          TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_call_supersede(runtime, call, tick.group, 0) == TREVRPC_RESULT_OK);
    options.method = text("/trevrpc.ffi.test.HeldEcho/Release");
    CHECK(trevrpc_call_unary(runtime, channel, &options, bytes(NULL, 0), &release) ==
          TREVRPC_RESULT_OK);
    request = echo(buffer, "newest", 6);
    for (int calls = 2; calls > 0;) {
        /* A refused send is tried again when the next event comes, SEND_READY at the latest. */
        if (!finished) {
            result = trevrpc_call_send(runtime, call, request, &tick);
            CHECK(result == TREVRPC_RESULT_OK || result == TREVRPC_RESULT_WOULD_BLOCK);
            if (result == TREVRPC_RESULT_OK) {
                CHECK(trevrpc_call_finish(runtime, call) == TREVRPC_RESULT_OK);
                finished = true;
            }
        }
        TrevrpcEvent event = next(runtime);
        const uint8_t *body;
        if (event.kind == TREVRPC_EVENT_KIND_CALL_ENDED) {
            CHECK(event.code == 0);
            calls--;
        } else if (event.kind == TREVRPC_EVENT_KIND_MESSAGE && event.handle == call) {
            received++;
            newest |= echoed(&event, &body) == 6 && memcmp(body, "newest", 6) == 0;
        } else {
            CHECK(event.kind == TREVRPC_EVENT_KIND_SEND_READY || event.handle == release);
        }
        trevrpc_event_release(&event);
    }
    printf("supersede: sent %d messages, of which %d arrived, the newest included\n", sent + 1,
           received + 1);
    CHECK(newest);
    CHECK(received < sent);
    CHECK(trevrpc_call_supersede(runtime, call, 0, 0) == TREVRPC_RESULT_ENDED);
}

static void test_bidi(TrevrpcRuntime *runtime, uint64_t channel) {
    uint64_t call = open_bidi(runtime, channel, ECHO_BIDI, TREVRPC_DELIVERY_RELIABLE);
    char message[16];
    uint8_t buffer[64];

    for (int i = 0; i < 200; i++) {
        int len = snprintf(message, sizeof message, "message %d", i);
        CHECK(trevrpc_call_send(runtime, call, echo(buffer, message, (size_t)len), NULL) ==
              TREVRPC_RESULT_OK);
        expect_echo(runtime, call, message);
    }
    CHECK(trevrpc_call_finish(runtime, call) == TREVRPC_RESULT_OK);
    expect_end(runtime, call, 0);
}

/* A game loop at about 200 frames a second: each frame sends the player's state and handles
 * whatever arrived, without ever waiting for the network. The frames count once the first state
 * came back, however long the call takes to open. */
static void test_datagrams(TrevrpcRuntime *runtime, uint64_t channel) {
    enum { FRAMES = 100 };
    uint64_t call = open_bidi(runtime, channel, "/trevrpc.interop.v1.UnreliableEcho/Bidi",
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
            TrevrpcResult result = trevrpc_call_send(runtime, call, echo(buffer, state, (size_t)len), NULL);
            CHECK(result == TREVRPC_RESULT_OK || result == TREVRPC_RESULT_WOULD_BLOCK);
            sent += result == TREVRPC_RESULT_OK;
        } else if (frame == FRAMES) {
            CHECK(trevrpc_call_finish(runtime, call) == TREVRPC_RESULT_OK);
        }
        CHECK(trevrpc_runtime_poll(runtime, events, 16, 0, &count) == TREVRPC_RESULT_OK);
        for (size_t i = 0; i < count; i++) {
            CHECK(events[i].handle == call);
            received += events[i].kind == TREVRPC_EVENT_KIND_MESSAGE;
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

/* Sends large messages without polling until the call refuses one, and then reads every echo. */
static void test_backpressure(TrevrpcRuntime *runtime, uint64_t channel) {
    uint64_t call = open_bidi(runtime, channel, ECHO_BIDI, TREVRPC_DELIVERY_RELIABLE);
    static char message[LARGE];
    static uint8_t buffer[LARGE + ECHO_OVERHEAD];
    TrevrpcBytes request = echo(buffer, message, LARGE);
    TrevrpcResult result = TREVRPC_RESULT_OK;
    int sent = 0, received = 0;
    bool finished = false;
    const uint8_t *body;

    /* The call is open once the first echo is back, so that a refusal is for want of room. */
    CHECK(trevrpc_call_send(runtime, call, request, NULL) == TREVRPC_RESULT_OK);
    TrevrpcEvent first = next(runtime);
    CHECK(first.kind == TREVRPC_EVENT_KIND_MESSAGE && echoed(&first, &body) == LARGE);
    trevrpc_event_release(&first);
    /* A refusal only counts once the call stays refused. */
    for (int attempts = 0; attempts < 100 && sent < 100000;) {
        result = trevrpc_call_send(runtime, call, request, NULL);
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
        TrevrpcEvent event = next(runtime);
        if (event.kind == TREVRPC_EVENT_KIND_SEND_READY) {
            if (!finished) {
                CHECK(trevrpc_call_finish(runtime, call) == TREVRPC_RESULT_OK);
                CHECK(trevrpc_call_send(runtime, call, request, NULL) == TREVRPC_RESULT_FINISHED);
                finished = true;
            }
        } else {
            CHECK(event.kind == TREVRPC_EVENT_KIND_MESSAGE);
            CHECK(echoed(&event, &body) == LARGE);
            received++;
        }
        trevrpc_event_release(&event);
    }
    printf("backpressure: refused after %d messages, and echoed them all\n", sent);
    expect_end(runtime, call, 0);
}

/* Takes the next message into `message`, past any SEND_READY, unless none arrives in time. */
static bool next_message(TrevrpcRuntime *runtime, uint32_t timeout_ms, TrevrpcEvent *message) {
    size_t count;
    do {
        CHECK(trevrpc_runtime_poll(runtime, message, 1, timeout_ms, &count) == TREVRPC_RESULT_OK);
    } while (count == 1 && message->kind == TREVRPC_EVENT_KIND_SEND_READY);
    CHECK(count == 0 || message->kind == TREVRPC_EVENT_KIND_MESSAGE);
    return count == 1;
}

/* A call whose messages are polled but kept reads no further, so that a binding that polls
 * everything as it arrives still holds the server back. */
static void test_held_messages(TrevrpcRuntime *runtime, uint64_t channel) {
    enum { SENT = 200, ROOM = 64, QUIET_MS = 200 };
    uint64_t call = open_bidi(runtime, channel, ECHO_BIDI, TREVRPC_DELIVERY_RELIABLE);
    static TrevrpcEvent held[SENT];
    TrevrpcEvent extra;
    uint8_t buffer[64];
    TrevrpcBytes request = echo(buffer, "held", 4);
    const uint8_t *body;
    int count = 0;

    for (int sent = 0, refused = 0; sent < SENT;) {
        TrevrpcResult result = trevrpc_call_send(runtime, call, request, NULL);
        if (result == TREVRPC_RESULT_OK) {
            sent++;
            continue;
        }
        /* The call may still be opening. */
        CHECK(result == TREVRPC_RESULT_WOULD_BLOCK && ++refused < WAIT_MS);
        nanosleep(&(struct timespec){0, 1000 * 1000}, NULL);
    }
    CHECK(trevrpc_call_finish(runtime, call) == TREVRPC_RESULT_OK);
    while (count < ROOM) CHECK(next_message(runtime, WAIT_MS, &held[count++]));
    CHECK(!next_message(runtime, QUIET_MS, &extra));

    /* Releasing one makes room for one. */
    trevrpc_event_release(&held[0]);
    CHECK(next_message(runtime, WAIT_MS, &held[count++]));
    CHECK(!next_message(runtime, QUIET_MS, &extra));

    for (int i = 1; i < count; i++) {
        CHECK(echoed(&held[i], &body) == 4);
        trevrpc_event_release(&held[i]);
    }
    for (; count < SENT; count++) {
        CHECK(next_message(runtime, WAIT_MS, &extra));
        trevrpc_event_release(&extra);
    }
    expect_end(runtime, call, 0);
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
static void test_wake(TrevrpcRuntime *runtime, uint64_t channel) {
    enum { CALLS = 500 };
    Signal signal = {PTHREAD_MUTEX_INITIALIZER, PTHREAD_COND_INITIALIZER, 0, 0};
    Signal late = {PTHREAD_MUTEX_INITIALIZER, PTHREAD_COND_INITIALIZER, 0, 0};
    TrevrpcCallOptions options = {0};
    TrevrpcEvent events[3];
    uint8_t buffer[64];
    TrevrpcBytes request = echo(buffer, "wake", 4);
    uint64_t call;
    size_t count;
    int ended = 0;

    CHECK(trevrpc_runtime_set_wake(NULL, wake, &signal) == TREVRPC_RESULT_INVALID_ARGUMENT);
    CHECK(trevrpc_runtime_set_wake(runtime, wake, &signal) == TREVRPC_RESULT_OK);
    CHECK(wakes(&signal) == 0);
    options.method = text("/trevrpc.interop.v1.Echo/Unary");
    for (int i = 0; i < CALLS; i++)
        CHECK(trevrpc_call_unary(runtime, channel, &options, request, &call) == TREVRPC_RESULT_OK);
    while (ended < CALLS) {
        wait_wake(&signal);
        do {
            CHECK(trevrpc_runtime_poll(runtime, events, 3, 0, &count) == TREVRPC_RESULT_OK);
            for (size_t i = 0; i < count; i++) {
                ended += events[i].kind == TREVRPC_EVENT_KIND_CALL_ENDED;
                trevrpc_event_release(&events[i]);
            }
        } while (count == 3);
    }
    printf("wake: %d wakes for %d calls\n", wakes(&signal), CALLS);

    /* An event that is queued already wakes at once, and only whoever was set last. */
    signal.seen = wakes(&signal);
    CHECK(trevrpc_call_unary(runtime, channel, &options, request, &call) == TREVRPC_RESULT_OK);
    int before;
    for (;;) {
        wait_wake(&signal);
        CHECK(trevrpc_runtime_set_wake(runtime, NULL, NULL) == TREVRPC_RESULT_OK);
        before = wakes(&signal);
        CHECK(trevrpc_runtime_set_wake(runtime, wake, &late) == TREVRPC_RESULT_OK);
        if (wakes(&late) > 0) break;
        /* The wake was a late one of the calls above, whose events were polled already. */
        signal.seen = before;
        CHECK(trevrpc_runtime_set_wake(runtime, wake, &signal) == TREVRPC_RESULT_OK);
    }
    expect_echo(runtime, call, "wake");
    expect_end(runtime, call, 0);
    CHECK(wakes(&signal) == before);
    CHECK(trevrpc_runtime_set_wake(runtime, NULL, NULL) == TREVRPC_RESULT_OK);
}

static void test_cancel(TrevrpcRuntime *runtime, uint64_t channel) {
    uint64_t call = open_bidi(runtime, channel, ECHO_BIDI, TREVRPC_DELIVERY_RELIABLE);
    TrevrpcCallOptions options = {0};
    uint8_t buffer[64];
    TrevrpcBytes request = echo(buffer, "ping", 4);

    CHECK(trevrpc_call_send(runtime, call, request, NULL) == TREVRPC_RESULT_OK);
    expect_echo(runtime, call, "ping");
    CHECK(trevrpc_call_cancel(runtime, call) == TREVRPC_RESULT_OK);
    expect_end(runtime, call, CANCELLED);
    CHECK(trevrpc_call_send(runtime, call, request, NULL) == TREVRPC_RESULT_ENDED);

    /* Cancelled before it could open. */
    call = open_bidi(runtime, channel, ECHO_BIDI, TREVRPC_DELIVERY_RELIABLE);
    CHECK(trevrpc_call_cancel(runtime, call) == TREVRPC_RESULT_OK);
    expect_end(runtime, call, CANCELLED);

    options.method = text(ECHO_BIDI);
    options.timeout_ms = 50;
    CHECK(trevrpc_call_bidi(runtime, channel, &options, &call) == TREVRPC_RESULT_OK);
    expect_end(runtime, call, DEADLINE_EXCEEDED);
}

enum { THREADS = 4, THREAD_CALLS = 200 };

typedef struct Caller {
    TrevrpcRuntime *runtime;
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
        uint64_t call;
        options.method = text(ECHO_BIDI);
        options.user_data = caller->first + i;
        CHECK(trevrpc_call_bidi(caller->runtime, caller->channel, &options, &call) ==
              TREVRPC_RESULT_OK);
        for (uint64_t message = 0; message < i % 5; message++)
            trevrpc_call_send(caller->runtime, call, request, NULL);
        if (i % 2 == 0) CHECK(trevrpc_call_finish(caller->runtime, call) == TREVRPC_RESULT_OK);
        /* May find the call ended already. */
        if (i % 3 != 0 || i % 2 != 0) trevrpc_call_cancel(caller->runtime, call);
    }
    return NULL;
}

/* Every call gets one CALL_ENDED, and nothing after it, however its end races with its sends. */
static void test_threads(TrevrpcRuntime *runtime, uint64_t channel) {
    static bool ended[THREADS * THREAD_CALLS];
    pthread_t threads[THREADS];
    Caller callers[THREADS];
    int remaining = THREADS * THREAD_CALLS, succeeded = 0;

    for (uint64_t i = 0; i < THREADS; i++) {
        callers[i] = (Caller){runtime, channel, i * THREAD_CALLS};
        CHECK(pthread_create(&threads[i], NULL, run_caller, &callers[i]) == 0);
    }
    while (remaining > 0) {
        TrevrpcEvent event = next(runtime);
        CHECK(!ended[event.user_data]);
        if (event.kind == TREVRPC_EVENT_KIND_CALL_ENDED) {
            if (event.code != 0 && event.code != CANCELLED)
                fprintf(stderr, "call %llu ended with code %u: %.*s\n",
                        (unsigned long long)event.user_data, event.code, (int)event.len,
                        event.data ? (const char *)event.data : "");
            CHECK(event.code == 0 || event.code == CANCELLED);
            succeeded += event.code == 0;
            ended[event.user_data] = true;
            remaining--;
        }
        trevrpc_event_release(&event);
    }
    for (int i = 0; i < THREADS; i++) CHECK(pthread_join(threads[i], NULL) == 0);

    TrevrpcEvent event;
    size_t count;
    CHECK(trevrpc_runtime_poll(runtime, &event, 1, 50, &count) == TREVRPC_RESULT_OK);
    CHECK(count == 0);
    /* At least those that nothing cancelled. */
    CHECK(succeeded >= THREADS * (THREAD_CALLS / 6));
    printf("threads: %d of %d calls succeeded\n", succeeded, THREADS * THREAD_CALLS);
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
    test_arguments(runtime);
    uint64_t channel = connect(runtime, argv[1], roots, TREVRPC_CONGESTION_CONTROL_CUBIC);
    test_unary(runtime, channel);
    test_metadata(runtime, channel);
    test_details(runtime, channel);
    test_bidi(runtime, channel);
    test_datagrams(runtime, channel);
    test_backpressure(runtime, channel);
    test_held_messages(runtime, channel);
    test_wake(runtime, channel);
    test_supersede(runtime, channel);
    test_cancel(runtime, channel);
    test_threads(runtime, channel);

    /* A game engine reloads its code in the middle of a call: the old runtime goes away with
     * everything in it but the event the application holds, and a new one starts over. */
    uint64_t call = open_bidi(runtime, channel, ECHO_BIDI, TREVRPC_DELIVERY_RELIABLE);
    CHECK(trevrpc_call_send(runtime, call, echo(buffer, "held", 4), NULL) == TREVRPC_RESULT_OK);
    TrevrpcEvent held = next(runtime);
    CHECK(held.kind == TREVRPC_EVENT_KIND_MESSAGE);
    trevrpc_runtime_free(runtime);
    const uint8_t *message;
    CHECK(echoed(&held, &message) == 4 && memcmp(message, "held", 4) == 0);
    trevrpc_event_release(&held);

    /* The new runtime's channel sends with BBRv3. */
    runtime = trevrpc_runtime_new(0);
    CHECK(runtime != NULL);
    channel = connect(runtime, argv[1], roots, TREVRPC_CONGESTION_CONTROL_BBR3);
    CHECK(channel != 0);
    test_unary(runtime, channel);
    CHECK(trevrpc_channel_close(runtime, channel) == TREVRPC_RESULT_OK);
    TrevrpcEvent event = next(runtime);
    CHECK(event.kind == TREVRPC_EVENT_KIND_CHANNEL_CLOSED && event.code == 0);
    trevrpc_event_release(&event);
    CHECK(trevrpc_channel_close(runtime, channel) == TREVRPC_RESULT_ENDED);
    trevrpc_runtime_free(runtime);
    trevrpc_runtime_free(NULL);
    printf("ok\n");
    return 0;
}
