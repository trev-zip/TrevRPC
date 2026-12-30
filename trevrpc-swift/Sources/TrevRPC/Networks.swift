// Following a device from one network to another, for ``ChannelOptions/multipath``.

import Synchronization

#if canImport(Network)
    import Dispatch
    internal import Network
#endif

/// The networks of a device, as far as a channel cares, and what it does when they change.
struct NetworkState {
    /// The network that connections use unless told otherwise.
    struct Default: Equatable {
        /// The name of its interface, such as `en0`.
        var interface: String
        /// Its routers, which tell one Wi-Fi from another. The system may name them only later.
        var gateways: Set<String>
        /// Whether another network may stand in for it: not for a VPN, which its user chose for what the
        /// device sends, nor for mobile data, which is the only one there is.
        var allowsBackup: Bool

        fileprivate func isSame(as other: Self) -> Bool {
            interface == other.interface
                && (gateways.isEmpty || other.gateways.isEmpty || !gateways.isDisjoint(with: other.gateways))
        }
    }

    enum Action: Equatable {
        /// Move to the network that is the default now.
        case follow
        /// Keep a backup path over the interface of this name, or none.
        case backUp(String?)
    }

    private var current: Default?
    private var isLost = false
    private var cellular: String?
    private var backup: String?

    /// The default network is `network` now, or there is none.
    mutating func defaultChanged(to network: Default?) -> [Action] {
        guard var network else {
            isLost = true
            return []
        }
        let moved = current.map { isLost || !$0.isSame(as: network) } ?? false
        // Its routers are still those known, or the next network could pass for this one.
        if !moved, network.gateways.isEmpty { network.gateways = current?.gateways ?? [] }
        current = network
        isLost = false
        return (moved ? [.follow] : []) + updateBackup()
    }

    /// Mobile data is on the interface `name` now, or not to be used.
    mutating func cellularChanged(to name: String?) -> [Action] {
        cellular = name
        return updateBackup()
    }

    private mutating func updateBackup() -> [Action] {
        let wanted = current?.allowsBackup == true ? cellular : nil
        if wanted == backup { return [] }
        backup = wanted
        return [.backUp(wanted)]
    }
}

#if canImport(Network)
    /// Watches the device's networks until it is released.
    final class NetworkFollower: Sendable {
        private let monitors = [NWPathMonitor(), NWPathMonitor(requiredInterfaceType: .cellular)]

        /// Calls `act` on a queue of its own, for one action after another.
        init(_ act: @escaping @Sendable (NetworkState.Action) -> Void) {
            let queue = DispatchQueue(label: "zip.trev.trevrpc.networks")
            let state = SharedState()
            monitors[0].pathUpdateHandler = { path in
                state.update { $0.defaultChanged(to: NetworkState.Default(path)) }.forEach(act)
            }
            monitors[1].pathUpdateHandler = { path in
                // The user asked to save mobile data in Low Data Mode.
                let isUsable = path.status == .satisfied && !path.isConstrained
                let interface = path.availableInterfaces.first { $0.type == .cellular }
                state.update { $0.cellularChanged(to: isUsable ? interface?.name : nil) }.forEach(act)
            }
            for monitor in monitors {
                monitor.start(queue: queue)
            }
        }

        deinit {
            for monitor in monitors {
                monitor.cancel()
            }
        }
    }

    private final class SharedState: Sendable {
        private let state = Mutex(NetworkState())

        func update(_ change: (inout NetworkState) -> [NetworkState.Action]) -> [NetworkState.Action] {
            state.withLock { change(&$0) }
        }
    }

    extension NetworkState.Default {
        fileprivate init?(_ path: NWPath) {
            guard path.status == .satisfied, let interface = path.availableInterfaces.first else { return nil }
            self.init(
                interface: interface.name,
                gateways: Set(path.gateways.map { "\($0)" }),
                allowsBackup: interface.type == .wifi || interface.type == .wiredEthernet)
        }
    }
#else
    /// Elsewhere nothing tells of the networks.
    final class NetworkFollower: Sendable {
        init(_: @escaping @Sendable (NetworkState.Action) -> Void) {}
    }
#endif
