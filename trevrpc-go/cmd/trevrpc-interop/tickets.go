// trevrpc-go/cmd/trevrpc-interop/tickets.go and bench/baseline/go/tickets.go are
// the same file, copied because the baseline does not depend on TrevRPC.
// bench/test_copies.py checks that they stay the same.

package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"sync"
	"time"
)

// sessionTicketTimeout bounds how long a client waits for the session ticket
// of a connection, which the server sends after the handshake.
const sessionTicketTimeout = 5 * time.Second

// ticketCache is a TLS session cache of one session that counts the sessions
// the server's session tickets store in it, so that a client can wait for the
// ticket of the connection it just made.
type ticketCache struct {
	tls.ClientSessionCache
	mu sync.Mutex
	// stored counts the sessions stored so far, and changed is closed, and
	// replaced, whenever one is.
	stored  uint64
	changed chan struct{}
}

func newTicketCache() *ticketCache {
	return &ticketCache{ClientSessionCache: tls.NewLRUClientSessionCache(1), changed: make(chan struct{})}
}

func (c *ticketCache) Put(key string, session *tls.ClientSessionState) {
	c.ClientSessionCache.Put(key, session)
	if session == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stored++
	close(c.changed)
	c.changed = make(chan struct{})
}

// count returns how many sessions the cache has stored so far.
func (c *ticketCache) count() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stored
}

// await waits until the cache has stored more than after sessions, for at most
// sessionTicketTimeout.
func (c *ticketCache) await(ctx context.Context, after uint64) error {
	timeout := time.NewTimer(sessionTicketTimeout)
	defer timeout.Stop()
	for {
		c.mu.Lock()
		stored, changed := c.stored, c.changed
		c.mu.Unlock()
		if stored > after {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		case <-timeout.C:
			return fmt.Errorf("no session ticket within %v", sessionTicketTimeout)
		}
	}
}
