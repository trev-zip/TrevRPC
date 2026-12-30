package zip.trev.trevrpc

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.DelicateCoroutinesApi
import kotlinx.coroutines.GlobalScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import java.io.File
import java.util.concurrent.TimeUnit

/** What [ExitingProgram] leaves behind when it returns. */
enum class Leaves { NOTHING, ITS_CHANNEL, A_RUNNING_CALL }

/** A program of its own, as Gradle ends the JVM of the tests whatever threads are left. */
internal object ExitingProgram {
    @OptIn(DelicateCoroutinesApi::class)
    @JvmStatic
    fun main(arguments: Array<String>) =
        runBlocking {
            val (leaves, port, certificate) = arguments
            val verifier = ServerVerifier.trusting(readCertificate(File(certificate)))
            val channel = RpcChannel("https://127.0.0.1:$port", RpcChannelOptions(TransportPolicy.QUIC, "localhost", verifier = verifier))
            val client = Client(channel)
            println(client.unary(Echo.unary, "a"))
            when (Leaves.valueOf(leaves)) {
                Leaves.NOTHING -> {
                    channel.close()
                }

                Leaves.ITS_CHANNEL -> {}

                Leaves.A_RUNNING_CALL -> {
                    // Messages go on arriving while the JVM ends.
                    val running = CompletableDeferred<Unit>()
                    GlobalScope.launch {
                        val call = client.openBidirectionalStreaming(Echo.bidirectional)
                        while (true) {
                            call.send("b")
                            call.receive()
                            running.complete(Unit)
                        }
                    }
                    running.await()
                }
            }
        }
}

class ExitTest {
    @ParameterizedTest
    @EnumSource(Leaves::class)
    fun `a program ends once its main returned`(leaves: Leaves) =
        TestServer().use { server ->
            val library = "zip.trev.trevrpc.library"
            val process =
                ProcessBuilder(
                    File(System.getProperty("java.home"), "bin/java").path,
                    "--enable-native-access=ALL-UNNAMED",
                    "-Xcheck:jni",
                    "-D$library=${System.getProperty(library)}",
                    "-cp",
                    System.getProperty("java.class.path"),
                    ExitingProgram::class.java.name,
                    leaves.name,
                    "${server.quicPort}",
                    server.certificateFile.path,
                ).redirectError(ProcessBuilder.Redirect.INHERIT).start()
            try {
                // Its output ends when it does, so reading that first could wait for good.
                assertTrue(process.waitFor(60, TimeUnit.SECONDS), "it is still running")
                val output = process.inputStream.bufferedReader().readText()
                assertEquals(0, process.exitValue(), output)
                assertEquals("a\n", output)
            } finally {
                process.destroyForcibly().waitFor()
            }
        }
}
