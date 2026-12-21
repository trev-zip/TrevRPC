// Wire bytes: what the client's TCP connection sends and receives.

import NIOCore
import Synchronization

/// The bytes a client's TCP connections send and receive, counted by a ByteCountingHandler at the
/// socket end of each one's channel pipeline, below the TLS handler. So it counts the TLS records
/// on the TCP stream (HTTP/2 frames or HTTP/1.1 messages, TLS record headers and authentication
/// tags, the handshake and session tickets), as the Go baseline's counting net.Conn does: the
/// closest analogue of the UDP payload bytes the QUIC clients report. Neither includes IP or TCP
/// headers.
final class WireCounter: Sendable {
    /// Whether the handler sees each connection from its start. grpc-swift's transport adds it as
    /// the TCP connection is created; AsyncHTTPClient only once the connection is up, after its TLS
    /// handshake and protocol negotiation (and over HTTP/2, the SETTINGS exchange), which it does
    /// not count. A connection opened between two samples then makes the bytes between them
    /// unknown.
    let seesWholeConnections: Bool
    private let read = Atomic<UInt64>(0)
    private let written = Atomic<UInt64>(0)
    private let opened = Atomic<Int>(0)

    init(seesWholeConnections: Bool = true) {
        self.seesWholeConnections = seesWholeConnections
    }

    /// How many connections the counter has been added to.
    var connections: Int { opened.load(ordering: .relaxed) }

    /// Adds a ByteCountingHandler for this counter at the socket end of `channel`'s pipeline.
    func count(_ channel: any Channel) -> EventLoopFuture<Void> {
        opened.add(1, ordering: .relaxed)
        return channel.eventLoop.submit {
            try channel.pipeline.syncOperations.addHandler(ByteCountingHandler(self), position: .first)
        }
    }

    /// Every byte transferred in either direction so far.
    func total() -> UInt64 {
        read.load(ordering: .relaxed) + written.load(ordering: .relaxed)
    }

    func didRead(_ bytes: Int) {
        read.add(UInt64(bytes), ordering: .relaxed)
    }

    func didWrite(_ bytes: Int) {
        written.add(UInt64(bytes), ordering: .relaxed)
    }
}

/// Counts what passes it into a WireCounter, and passes it on unchanged.
final class ByteCountingHandler: ChannelDuplexHandler {
    typealias InboundIn = ByteBuffer
    typealias InboundOut = ByteBuffer
    typealias OutboundIn = IOData
    typealias OutboundOut = IOData

    private let counter: WireCounter

    init(_ counter: WireCounter) {
        self.counter = counter
    }

    func channelRead(context: ChannelHandlerContext, data: NIOAny) {
        counter.didRead(Self.unwrapInboundIn(data).readableBytes)
        context.fireChannelRead(data)
    }

    func write(context: ChannelHandlerContext, data: NIOAny, promise: EventLoopPromise<Void>?) {
        counter.didWrite(Self.unwrapOutboundIn(data).readableBytes)
        context.write(data, promise: promise)
    }
}
