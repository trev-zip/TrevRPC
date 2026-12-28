// A channel's compression settings. See wiki/Compression.md.

internal import TrevRPCNative

/// The default memory budget of a channel's stream compression: room for 64 bidirectional calls that
/// compress both directions with zstd and field compression, about 1.2 MiB each.
public let defaultStreamCompressionMemory = 96 * 1024 * 1024

/// A zstd dictionary, as `zstd --train` writes them, and the protobuf message types it compresses,
/// by full name. One without message types is offered and accepted, but this client compresses
/// nothing with it.
public struct CompressionDictionary: Sendable {
    public var data: [UInt8]
    public var messages: [String]

    public init(_ data: [UInt8], messages: [String] = []) {
        self.data = data
        self.messages = messages
    }
}

/// A channel's compression settings: dictionaries and the zstd level.
///
/// Compression without a dictionary and stream compression need no settings: a channel without
/// any uses them, at level 1, on the methods whose schema allows them.
public final class Compression: Sendable {
    /// The zstd level of every message the channel compresses; 1 by default. A level of 0 means 1, as
    /// in the other runtimes, not libzstd's default of 3.
    public let level: Int32
    let native: NativePointer

    /// Loads `dictionaries`, to compress at `level`, where 0 means 1, and a level outside libzstd's
    /// range the nearest in it. Throws `INVALID_ARGUMENT` for an invalid dictionary, an ID used twice, or
    /// a message type in two dictionaries.
    public init(dictionaries: [CompressionDictionary] = [], level: Int = 1) throws(RPCError) {
        let level = Int32(clamping: level == 0 ? 1 : level)
        var arena = Arena()
        let ranges = dictionaries.map { dictionary in
            (data: arena.add(dictionary.data), messages: dictionary.messages.map { arena.add($0) })
        }
        var failure: OpaquePointer?
        let raw = arena.withSlices { slice in
            // The names of every dictionary, one after another.
            let names = ranges.flatMap { $0.messages.map(slice) }
            return names.withUnsafeBufferPointer { names in
                var start = 0
                let native = ranges.map { range in
                    defer { start += range.messages.count }
                    return TrvDictionary(
                        data: slice(range.data), messages: names.baseAddress.map { $0 + start },
                        message_count: range.messages.count)
                }
                return native.withUnsafeBufferPointer { native in
                    trv_compression_new(level, native.baseAddress, native.count, &failure)
                }
            }
        }
        guard let raw else { throw RPCError(taking: failure!) }
        self.level = level
        native = NativePointer(raw: raw)
    }

    deinit {
        trv_compression_free(native.raw)
    }

    /// No dictionaries, at level 1.
    static let standard = try! Compression()
}
