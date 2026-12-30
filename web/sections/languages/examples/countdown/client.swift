import TrevRPC

let channel = try Channel(address: "example.com:50051")
defer { channel.close() }
let client = Countdown_V1_CountdownClient(channel)

let ticks = client.start(.with { $0.seconds = 3 })
for try await tick in ticks {
    print(tick.remaining)
}
