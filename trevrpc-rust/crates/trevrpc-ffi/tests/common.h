/* What the C tests share. */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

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
    UNIMPLEMENTED = 12,
    UNAVAILABLE = 14,
    UNAUTHENTICATED = 16
};
enum { WAIT_MS = 10000 };

static TrevrpcBytes bytes(const void *data, size_t len) {
    TrevrpcBytes result = {data, len};
    return result;
}

static TrevrpcBytes text(const char *value) { return bytes(value, strlen(value)); }

/* Takes the next event, which must come. */
static TrevrpcEvent next(TrevrpcQueue *queue) {
    TrevrpcEvent event;
    size_t count = 0;
    CHECK(trevrpc_queue_poll(queue, &event, 1, WAIT_MS, &count) == TREVRPC_RESULT_OK);
    CHECK(count == 1);
    return event;
}

/* Takes the next event of a kind other than SEND_READY, which only says that a send which was
 * refused may work now. */
static TrevrpcEvent next_kind(TrevrpcQueue *queue, TrevrpcEventKind kind, uint64_t handle) {
    TrevrpcEvent event;
    do {
        event = next(queue);
    } while (event.kind == TREVRPC_EVENT_KIND_SEND_READY);
    if (event.kind != kind)
        fprintf(stderr, "event %d, code %u: %.*s\n", (int)event.kind, event.code,
                (int)event.text.len, event.text.data ? (const char *)event.text.data : "");
    CHECK(event.kind == kind);
    CHECK(event.handle == handle);
    return event;
}
