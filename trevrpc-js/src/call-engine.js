/**
 * The property of a transport that runs calls itself instead of over streams it opens, as the
 * Channel of Node.js does over native QUIC: a method that takes the options of a call that starts
 * and returns the engine to run it, a promise of it while the transport connects, or undefined for
 * a call that goes over a stream of the transport after all. No transport of the browser has one.
 *
 * An engine has `unary(rpc, body, options)`, which returns a promise of the response, and
 * `stream(rpc, body, options, timed, holdsEnd, limits)`, which returns a call like the
 * BidirectionalStreamingCall in client.js, with the limits of responseLimits(). `rpc` is the method as createClient() describes it, `body`
 * the encoded request of a method that does not stream it, and `options` the merged call options.
 */
export const CallEngine = Symbol("trevrpc.callEngine");
