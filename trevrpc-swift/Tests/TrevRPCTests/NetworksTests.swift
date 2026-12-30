// What a channel does when the device's networks change.

import Foundation
import SwiftProtobuf
import TestSupport
import Testing

@testable import TrevRPC

#if canImport(Darwin)
    import Darwin
#elseif canImport(Glibc)
    import Glibc
#elseif canImport(Musl)
    import Musl
#endif

#if canImport(Darwin)
    private let loopback = "lo0"
#else
    private let loopback = "lo"
#endif

/// How many sockets of this process are bound to the loopback interface, which only backup paths do.
private func socketsOnLoopback() -> Int {
    let descriptors = (try? FileManager.default.contentsOfDirectory(atPath: "/dev/fd")) ?? []
    return descriptors.compactMap { Int32($0) }.count { descriptor in
        #if canImport(Darwin)
            var index: UInt32 = 0
            var length = socklen_t(MemoryLayout<UInt32>.size)
            return getsockopt(descriptor, IPPROTO_IP, IP_BOUND_IF, &index, &length) == 0
                && index == if_nametoindex(loopback)
        #else
            var name = [UInt8](repeating: 0, count: Int(IFNAMSIZ))
            var length = socklen_t(name.count)
            return getsockopt(descriptor, SOL_SOCKET, SO_BINDTODEVICE, &name, &length) == 0
                && name.starts(with: Array(loopback.utf8) + [0])
        #endif
    }
}

@Suite struct NetworkStateTests {
    private func wifi(_ gateways: Set<String> = ["192.0.2.1"]) -> NetworkState.Default {
        NetworkState.Default(interface: "en0", gateways: gateways, allowsBackup: true)
    }
    private let cellular = NetworkState.Default(interface: "pdp_ip0", gateways: [], allowsBackup: false)
    private let vpn = NetworkState.Default(interface: "utun4", gateways: [], allowsBackup: false)

    @Test func mobileDataBacksUpWiFi() {
        var state = NetworkState()
        #expect(state.cellularChanged(to: "pdp_ip0") == [])
        #expect(state.defaultChanged(to: wifi()) == [.backUp("pdp_ip0")])
        #expect(state.cellularChanged(to: "pdp_ip0") == [])
        #expect(state.cellularChanged(to: nil) == [.backUp(nil)])
        #expect(state.cellularChanged(to: "pdp_ip1") == [.backUp("pdp_ip1")])
    }

    @Test func aChannelFollowsTheDefaultNetwork() {
        var state = NetworkState()
        _ = state.cellularChanged(to: "pdp_ip0")
        _ = state.defaultChanged(to: wifi())
        // It moves before it lets go of the path that carries its calls.
        #expect(state.defaultChanged(to: cellular) == [.follow, .backUp(nil)])
        #expect(state.defaultChanged(to: wifi()) == [.follow, .backUp("pdp_ip0")])
        #expect(state.defaultChanged(to: wifi(["198.51.100.1"])) == [.follow])
    }

    @Test func theSameNetworkIsNotFollowed() {
        var state = NetworkState()
        #expect(state.defaultChanged(to: wifi([])) == [])
        #expect(state.defaultChanged(to: wifi()) == [])
        #expect(state.defaultChanged(to: wifi(["192.0.2.1", "fe80::1"])) == [])
        #expect(state.defaultChanged(to: wifi(["fe80::1"])) == [])
        // Routers that are not named for a moment do not hide a move.
        #expect(state.defaultChanged(to: wifi([])) == [])
        #expect(state.defaultChanged(to: wifi(["fe80::1"])) == [])
        #expect(state.defaultChanged(to: wifi([])) == [])
        #expect(state.defaultChanged(to: wifi(["fe80::2"])) == [.follow])
        // It may have another address once it is back.
        #expect(state.defaultChanged(to: nil) == [])
        #expect(state.defaultChanged(to: wifi(["fe80::2"])) == [.follow])
    }

    @Test func nothingGoesAroundAVPN() {
        var state = NetworkState()
        _ = state.cellularChanged(to: "pdp_ip0")
        #expect(state.defaultChanged(to: vpn) == [])
        #expect(state.defaultChanged(to: wifi()) == [.follow, .backUp("pdp_ip0")])
        #expect(state.defaultChanged(to: vpn) == [.follow, .backUp(nil)])
    }

    @Test func aLostNetworkKeepsTheBackup() {
        var state = NetworkState()
        _ = state.cellularChanged(to: "pdp_ip0")
        _ = state.defaultChanged(to: wifi())
        #expect(state.defaultChanged(to: nil) == [])
    }
}

// One at a time, as they count the sockets of the process.
@Suite(.serialized, .timeLimit(.minutes(1))) struct MultipathTests {
    @Test func aBackupPathHasASocketOnItsInterface() async throws {
        let server = try TestServer()
        let channel = try server.channel(.quic, ChannelOptions(multipath: true))
        defer { channel.close() }
        channel.follow(.backUp(loopback))
        _ = try await channel.unary(Echo.unary, text("a"))
        try await until { socketsOnLoopback() == 1 }
        channel.follow(.backUp(nil))
        // It outlasts its path for a few seconds, and until the connection sends again.
        while socketsOnLoopback() > 0 { _ = try await channel.unary(Echo.unary, text("a")) }
    }

    @Test func aChannelMovesWithItsCalls() async throws {
        let server = try TestServer()
        let channel = try server.channel(.quic, ChannelOptions(multipath: true))
        defer { channel.close() }
        let call = channel.bidiStream(Echo.bidi)
        try await call.send(text("before"))
        #expect(try await call.receive() == text("before"))
        let before = try await channel.unary(Echo.unary, text("peer"))
        channel.follow(.follow)
        // The server knows the new address once a packet came from it.
        while try await channel.unary(Echo.unary, text("peer")) == before {}
        try await call.send(text("after"))
        #expect(try await call.receive() == text("after"))
    }

    @Test func callsSurviveChangesOfTheNetwork() async throws {
        let server = try TestServer()
        let channel = try server.channel(.quic, ChannelOptions(multipath: true))
        // Before there is a connection too, which then takes it over.
        channel.follow(.backUp(loopback))
        let call = channel.bidiStream(Echo.bidi)
        for index in 0..<20 {
            try await call.send(text("\(index)"))
            #expect(try await call.receive() == text("\(index)"))
            channel.follow(index.isMultiple(of: 3) ? .follow : .backUp(index.isMultiple(of: 2) ? nil : loopback))
        }
        channel.follow(.backUp("trevrpc0"))
        #expect(try await channel.unary(Echo.unary, text("a")) == text("a"))
        channel.close()
        channel.follow(.follow)
        channel.follow(.backUp(loopback))
    }
}
