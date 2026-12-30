package trevrpc

import (
	"fmt"
	"time"
)

// WithMaxResponseMessages bounds how many messages the response stream of a
// call may have: one more fails the call with CodeResourceExhausted. There is
// no limit by default, and a negative one is refused with CodeInvalidArgument.
//
// Like WithMaxResponseStreamBodySize and WithStreamIdleTimeout, it guards a
// call against a server that streams without end, and does nothing for a unary
// call.
func WithMaxResponseMessages(limit int) CallOption {
	return func(config *callConfig) {
		config.responses.maxMessages = &limit
	}
}

// WithMaxResponseStreamBodySize bounds the bytes that the messages of the
// response stream of a call may add up to, each at its decompressed size: a
// message that goes past it fails the call with CodeResourceExhausted. There is
// no limit by default, and a negative one is refused with CodeInvalidArgument.
func WithMaxResponseStreamBodySize(limit int) CallOption {
	return func(config *callConfig) {
		config.responses.maxBodySize = &limit
	}
}

// WithStreamIdleTimeout bounds how long a Recv or RecvTimed of the call may
// wait for the next response message or the end, and Headers for the headers,
// before the call fails with CodeUnavailable. The time starts with the wait, and
// starts over when the headers arrive, so a caller may take its time between
// receives. There is no limit by default, and one that is not positive is
// refused with CodeInvalidArgument.
func WithStreamIdleTimeout(timeout time.Duration) CallOption {
	return func(config *callConfig) {
		config.responses.idleTimeout = &timeout
	}
}

// responseLimits are the limits a call sets on its response stream, each nil
// for none.
type responseLimits struct {
	maxMessages *int
	maxBodySize *int
	idleTimeout *time.Duration
}

func (l responseLimits) validate() error {
	switch {
	case l.maxMessages != nil && *l.maxMessages < 0:
		return InvalidArgument("maximum of response messages is negative")
	case l.maxBodySize != nil && *l.maxBodySize < 0:
		return InvalidArgument("maximum body size of the response stream is negative")
	case l.idleTimeout != nil && *l.idleTimeout <= 0:
		return InvalidArgument("stream idle timeout is not positive")
	}
	return nil
}

// budget returns what the response message streams of a call are charged to,
// or nil without a limit. It is apart from the counts of responseTally, which
// has the messages of every kind as the caller receives them: streams are
// read before that, and are refused before their payload is.
func (l responseLimits) budget() *bodyBudget {
	if l.maxMessages == nil && l.maxBodySize == nil {
		return nil
	}
	budget := &bodyBudget{direction: "response", max: -1, maxMessages: -1}
	if l.maxBodySize != nil {
		budget.max = int64(*l.maxBodySize)
	}
	if l.maxMessages != nil {
		budget.maxMessages = int64(*l.maxMessages)
	}
	return budget
}

// responseTally counts the messages a caller received.
type responseTally struct {
	messages int
	bodySize int
}

// chargeMessage counts one more message, and reports an error when that is one
// too many.
func (t *responseTally) chargeMessage(limits responseLimits) error {
	if limits.maxMessages != nil && t.messages >= *limits.maxMessages {
		return errTooManyMessages("response", int64(*limits.maxMessages))
	}
	t.messages++
	return nil
}

// chargeBody counts the bytes of a message, and reports an error when those are
// too many.
func (t *responseTally) chargeBody(limits responseLimits, size int) error {
	t.bodySize = saturatingAdd(t.bodySize, size)
	if limits.maxBodySize != nil && t.bodySize > *limits.maxBodySize {
		return errBodyTooLarge("response", int64(*limits.maxBodySize))
	}
	return nil
}

// errTooManyMessages is the error of a direction that has more messages than
// its limit.
func errTooManyMessages(direction string, limit int64) error {
	return ResourceExhausted(fmt.Sprintf("%s stream exceeded maximum of %d messages", direction, limit))
}

// errBodyTooLarge is the error of a direction that charged more bytes than its
// cumulative limit, whether on the call's stream or on a message stream.
func errBodyTooLarge(direction string, limit int64) error {
	return ResourceExhausted(fmt.Sprintf("%s stream exceeded maximum body size of %d bytes", direction, limit))
}
