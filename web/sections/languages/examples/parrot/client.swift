import TrevRPC

let channel = try Channel(address: "example.com:50051")
defer { channel.close() }
let client = Parrot_V1_ParrotClient(channel)

let call = client.repeat()
for text in ["hello", "pretty bird"] {
    try await call.send(.with { $0.text = text })
    if let reply = try await call.receive() {
        print(reply.text)
    }
}
await call.closeSend()
// The call succeeded once its replies end.
_ = try await call.receive()
