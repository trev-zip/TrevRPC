package qmux

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"
)

// stalledSession opens a session whose peer stops reading after the handshake,
// and has the session's writer block on it.
func stalledSession(t *testing.T, config Config) *Session {
	t.Helper()
	session, conn := openStalled(t, config)
	t.Cleanup(func() {
		_ = conn.Close()
		<-session.Done()
	})
	stream, err := session.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Write([]byte("data")); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	if len(stream.sendBuf) != 0 {
		t.Fatal("the writer did not take the data")
	}
	return session
}

// openStalled completes the handshake of a session whose peer reads no record
// but the first, over a connection that buffers nothing.
func openStalled(t *testing.T, config Config) (*Session, net.Conn) {
	t.Helper()
	conn, result := rawPeer(t, config)
	peer := NewStreamConn(conn, DefaultMaxRecordSize)
	if _, err := peer.ReadRecord(); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(record(appendTransportParameters(nil, &Draft02, testParameters()))); err != nil {
		t.Fatal(err)
	}
	opened := <-result
	if opened.err != nil {
		t.Fatal(opened.err)
	}
	return opened.session, conn
}

// wantReleasedAfter checks that session releases its connection when wait has
// passed, and not before.
func wantReleasedAfter(t *testing.T, session *Session, wait time.Duration) {
	t.Helper()
	start := time.Now()
	select {
	case <-session.Done():
		if took := time.Since(start); took != wait {
			t.Fatalf("session released after %v, want %v", took, wait)
		}
	case <-time.After(time.Hour):
		t.Fatal("session never released its connection")
	}
}

// TestCloseGivesUpOnAStalledPeer checks that CloseWithError releases the
// connection even though a peer that stopped reading blocks the writer.
func TestCloseGivesUpOnAStalledPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		session := stalledSession(t, Config{Parameters: testParameters(), CloseTimeout: 2 * time.Second})
		_ = session.CloseWithError(0, "bye")
		wantReleasedAfter(t, session, 2*time.Second+drainTimeout)
	})
}

// TestIdleTimeoutGivesUpOnAStalledPeer is TestCloseGivesUpOnAStalledPeer for a
// session that ends with the idle timeout.
func TestIdleTimeoutGivesUpOnAStalledPeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		params := testParameters()
		params.MaxIdleTimeout = 30 * time.Second
		session := stalledSession(t, Config{Parameters: params, CloseTimeout: 2 * time.Second})
		<-session.Context().Done()
		if err := context.Cause(session.Context()); !errors.Is(err, ErrIdleTimeout) {
			t.Fatalf("session ended with %v, want an idle timeout", err)
		}
		wantReleasedAfter(t, session, 2*time.Second+drainTimeout)
	})
}

// closeCounter is a RecordConn whose writes fail while the session is closing,
// and that counts the calls of Close.
type closeCounter struct {
	RecordConn
	fail   chan struct{}
	closed chan struct{}
}

func (c *closeCounter) WriteRecord([]byte) error {
	<-c.fail
	return net.ErrClosed
}

func (c *closeCounter) Close() error {
	c.closed <- struct{}{}
	return nil
}

// TestFailedWriteReleasesAClosingSession checks that a write that fails while
// the session is closing still closes the connection.
func TestFailedWriteReleasesAClosingSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn := &closeCounter{fail: make(chan struct{}), closed: make(chan struct{}, 4)}
		session := newSessionState(conn, RoleClient, Config{Parameters: testParameters()})
		session.control = append(session.control, []byte{frameTypePadding})
		go session.writeLoop()
		session.wakeWriter()
		synctest.Wait()
		_ = session.CloseWithError(0, "bye")
		close(conn.fail)
		<-session.Done()
		if len(conn.closed) == 0 {
			t.Fatal("the connection was never closed")
		}
	})
}
