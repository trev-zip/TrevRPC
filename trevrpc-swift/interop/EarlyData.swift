// The early-data scenario of interop/README.md.

import TrevRPC

/// Without an early address, a call on the scenarios' channel, which sends no early data. With one, a
/// call on a new channel, which has no session to resume yet, then, once its session ticket is in, a
/// call at once on a second channel, to the early address, that resumes that session, which the
/// server says ran from early data.
func earlyData(_ c: Clients) async throws {
    guard let newChannel = c.newEarlyChannel else {
        try await callEarlyData(c.channel, "late", early: "0")
        return
    }
    let first = try newChannel(nil)
    defer { first.close() }
    try await callEarlyData(first, "prime", early: "0")
    let resumed = try newChannel(try await first.waitForSession())
    defer { resumed.close() }
    try await callEarlyData(resumed, "early", early: "1")
}

/// Checks that `EarlyDataEcho.Unary` echoes `message`, and that the server says whether the call ran
/// from early data.
func callEarlyData(_ channel: Channel, _ message: String, early: String) async throws {
    let trailers = Recorded<Metadata>()
    let response = try await Trevrpc_Interop_V1_EarlyDataEchoClient(channel).unary(
        request(message), options: CallOptions(onResponseMetadata: { trailers.append($0) }))
    try expectResponse(response, message, 0)
    try expect([Metadata(strings: ["interop-early-data": early])], trailers.all, "trailers")
}
