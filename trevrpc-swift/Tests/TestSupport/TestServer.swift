// The server the tests call: trevrpc-rust/crates/trevrpc-pyo3/src/bin/test_server.rs, in a process
// of its own. Its documentation says what its methods and commands do.

import Dispatch
public import Foundation
import Synchronization
public import Testing

/// A running test server, which ends with this object.
public final class TestServer: Sendable {
    public struct Failure: Error, CustomStringConvertible {
        public var description: String
    }

    /// What the server saw since it was last asked, by method.
    public struct Seen: Decodable, Sendable {
        public var calls: [String: Int]
        public var cancelled: [String: Int]
    }

    private struct Ports: Decodable {
        var quic: Int
        var tcp: Int
    }

    private struct Pipes: @unchecked Sendable {
        var process: Process
        var input: FileHandle
        var output: FileHandle
    }

    private let pipes: Mutex<Pipes>
    /// Runs one command at a time, off Swift's cooperative threads, since reading blocks.
    private let queue = DispatchQueue(label: "test-server")
    private let directory: URL
    /// The server's certificate, in PEM.
    public let certificate: [UInt8]
    public let quicPort: Int
    public let tcpPort: Int

    /// Starts the server that `TREVRPC_TEST_SERVER` names.
    public init() throws {
        guard let path = ProcessInfo.processInfo.environment["TREVRPC_TEST_SERVER"] else {
            throw Failure(description: "TREVRPC_TEST_SERVER does not name the test server (see README.md)")
        }
        directory = FileManager.default.temporaryDirectory.appendingPathComponent("trevrpc-\(UUID().uuidString)")
        try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
        let file = directory.appendingPathComponent("cert.pem")
        let (input, output) = (Pipe(), Pipe())
        let process = Process()
        process.executableURL = URL(fileURLWithPath: path)
        process.arguments = [file.path]
        process.standardInput = input
        process.standardOutput = output
        try process.run()
        let pipes = Pipes(
            process: process, input: input.fileHandleForWriting, output: output.fileHandleForReading)
        let ports = try JSONDecoder().decode(Ports.self, from: Self.readLine(pipes.output))
        self.pipes = Mutex(pipes)
        quicPort = ports.quic
        tcpPort = ports.tcp
        certificate = Array(try Data(contentsOf: file))
    }

    deinit {
        // The end of its input ends the server.
        pipes.withLock { try? $0.input.close() }
        try? FileManager.default.removeItem(at: directory)
    }

    private static func readLine(_ output: FileHandle) throws -> Data {
        var line = Data()
        while let byte = try output.read(upToCount: 1), !byte.isEmpty {
            if byte[byte.startIndex] == UInt8(ascii: "\n") { return line }
            line.append(byte)
        }
        throw Failure(description: "the test server ended")
    }

    /// Sends the server a command, and returns its answer.
    @discardableResult
    public func command(_ command: String) async throws -> Data {
        try await withCheckedThrowingContinuation { continuation in
            queue.async {
                continuation.resume(
                    with: Result {
                        try self.pipes.withLock { pipes in
                            try pipes.input.write(contentsOf: Data((command + "\n").utf8))
                            return try Self.readLine(pipes.output)
                        }
                    })
            }
        }
    }

    public func seen() async throws -> Seen {
        try JSONDecoder().decode(Seen.self, from: try await command("stats"))
    }

    /// Waits until the server saw a call of `method` cancelled. The test's time limit bounds it.
    public func sawCancelled(_ method: String, sourceLocation: SourceLocation = #_sourceLocation) async throws {
        while try await seen().cancelled[method] == nil {
            if Task.isCancelled { throw gaveUp(on: "the server to see \(method) cancelled", sourceLocation) }
            // Cancelled with the test, which the next round reports.
            try? await Task.sleep(for: .milliseconds(5))
        }
    }

    /// The next priority that the call of `Prioritized` has, as `"<urgency> <incremental>"`.
    public func nextPriority() async throws -> String {
        try JSONDecoder().decode(
            [String].self, from: Data("[".utf8) + (try await command("priority")) + Data("]".utf8))[0]
    }
}
