import countdown.v1.CountdownClient
import countdown.v1.StartRequest
import zip.trev.trevrpc.RpcChannel

suspend fun countDown() {
    val channel = RpcChannel("https://example.com:50051")
    val client = CountdownClient(channel)

    val request =
        StartRequest
            .newBuilder()
            .setSeconds(3)
            .build()
    client.start(request).collect { tick ->
        println(tick.remaining)
    }

    channel.close()
}
