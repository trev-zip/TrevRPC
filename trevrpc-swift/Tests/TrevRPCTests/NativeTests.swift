// What passes between Swift and the runtime.

import Testing
import TrevRPCNative

@testable import TrevRPC

@Suite struct NativeTests {
    @Test func theRuntimeIsTheOneThisWasWrittenFor() {
        #expect(trv_abi_version() == UInt32(TRV_ABI_VERSION))
    }

    @Test func durationsAreNanosecondsRoundedUp() {
        #expect(Duration.zero.nanoseconds == 0)
        #expect(Duration.seconds(-1).nanoseconds == 0)
        #expect(Duration.milliseconds(1500).nanoseconds == 1_500_000_000)
        #expect(Duration(secondsComponent: 0, attosecondsComponent: 1).nanoseconds == 1)
        #expect(Duration(secondsComponent: 1, attosecondsComponent: 1_000_000_001).nanoseconds == 1_000_000_002)
        // The largest value means none.
        #expect(Duration.seconds(Int64.max).nanoseconds == UInt64.max - 1)
        #expect(Duration(nanoseconds: .max).nanoseconds == UInt64.max - 1)
        #expect(Duration(nanoseconds: 1_500_000_000) == .milliseconds(1500))
    }

    @Test func retryDelays() {
        // retry_delay { seconds: 1 nanos: 500000000 }
        #expect(RPCError.retryDelay([10, 8, 8, 1, 16, 128, 202, 181, 238, 1]) == .milliseconds(1500))
        #expect(RPCError.retryDelay([]) == nil || RPCError.retryDelay([]) == .zero)
        #expect(RPCError.retryDelay([255]) == nil)
        // A negative one.
        #expect(RPCError.retryDelay([10, 11, 8, 255, 255, 255, 255, 255, 255, 255, 255, 255, 1]) == nil)
        #expect(RPCError(.unavailable).retryDelay == nil)
    }

    @Test func compressionSettingsAreChecked() throws {
        #expect(try Compression(level: 0).level == 1)
        #expect(try Compression(level: 19).level == 19)
        #expect(try Compression(level: Int.max).level == .max)
        let error = #expect(throws: RPCError.self) {
            try Compression(dictionaries: [CompressionDictionary([1, 2, 3], messages: ["a.B"])])
        }
        #expect(error?.code == .invalidArgument && error?.message.isEmpty == false)
    }

    @Test func anUnknownCongestionControllerIsRefused() throws {
        var options = TrvChannelOptions()
        options.congestion_control = 2
        var failure: OpaquePointer?
        #expect(trv_channel_new(&options, &failure) == nil)
        #expect(RPCError(taking: try #require(failure)).code == .invalidArgument)
    }

    @Test func metadataIsNormalizedAndChecked() throws {
        #expect(try normalizeMetadata(["Key": [1]]) == ["key": [1]])
        let invalid: [Metadata] = [
            ["": []], ["trevrpc-a": []], ["ä": []], ["a b": []], [String(repeating: "a", count: 129): []],
            ["a": Array(repeating: 0, count: 8193)],
            Dictionary(uniqueKeysWithValues: (0..<65).map { ("\($0)", []) }),
        ]
        for metadata in invalid {
            #expect(throws: RPCError.self) { try normalizeMetadata(metadata) }
        }
    }
}
