import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.map
import parrot.v1.ParrotClient
import parrot.v1.Phrase
import zip.trev.trevrpc.RpcChannel

suspend fun talk() {
    val channel = RpcChannel("https://example.com:50051")
    val client = ParrotClient(channel)

    val phrases =
        flowOf("hello", "pretty bird").map { text ->
            Phrase.newBuilder().setText(text).build()
        }
    client.repeat(phrases).collect { reply ->
        println(reply.text)
    }

    channel.close()
}
