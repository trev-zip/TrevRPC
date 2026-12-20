package zip.trev.trevrpc.interop.bench

import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.File

/** A process's stat, with user and system time in ticks and the resident set in pages. */
private fun stat(
    user: Long,
    system: Long,
    rssPages: Long,
    name: String = "trev.trevrpc.interop",
) = "1234 ($name) S 1 1 1 0 -1 0 0 0 0 0 $user $system 0 0 20 0 30 0 5000 0 $rssPages 0 0\n"

private fun status(peakKilobytes: Long) = "Name:\tinterop\nVmPeak:\t 900000 kB\nVmHWM:\t  $peakKilobytes kB\nVmRSS:\t 1000 kB\n"

class UsageTest {
    @Test
    fun parsesTheCpuTimeAndResidentSetsOfAProcess() {
        val reading = parseUsage(stat(150, 30, 2000, name = "a) (b c"), status(81_920), 4096)

        assertEquals(UsageReading(150, 30, 2000L * 4096, 81_920L * 1024), reading)
    }

    @Test
    fun aTextWithoutTheFieldsIsNoReading() {
        assertNull(parseUsage("1234 (interop) S 1", status(1), 4096))
        assertNull(parseUsage(stat(1, 1, 1), "Name:\tinterop\n", 4096))
    }

    @Test
    fun readsItsOwnProcessFromProc(
        @TempDir proc: File,
    ) {
        File(proc, "stat").writeText(stat(7, 3, 10))
        File(proc, "status").writeText(status(64))

        assertEquals(UsageReading(7, 3, 40_960, 65_536), ProcSelfReader(100, 4096, proc).read())
        assertNull(ProcSelfReader(100, 4096, File(proc, "gone")).read())
    }

    @Test
    fun reportsTheWindowsCpuTimeInTheRunnersShape() {
        val usage =
            UsageWindow(
                start = UsageReading(100, 20, 1, 1),
                end = UsageReading(250, 70, 3_000_000, 1),
                after = UsageReading(260, 70, 1, 5_000_000),
                ticks = 100,
            )

        assertEquals(
            """{"user_s":1.5,"system_s":0.5,"cores":1.0,"cpu_us_per_msg":2000.0,""" +
                """"rss_bytes":3000000,"peak_rss_bytes":5000000}""",
            clientUsage(usage, 2.0, 1000).toString(),
        )
        assertEquals(
            """{"user_s":1.5,"system_s":0.5,"cores":1.0,"rss_bytes":3000000,"peak_rss_bytes":5000000}""",
            clientUsage(usage, 2.0, 0).toString(),
        )
    }

    /** A process that keeps one core busy in user space, by the virtual clock. */
    private class BusyProcess(
        private val clock: BenchClock,
    ) : UsageReader {
        val reads = mutableListOf<Long>()

        override val ticksPerSecond = 100L

        override fun read(): UsageReading {
            val now = clock.nanoTime()
            reads += now / MS
            return UsageReading(now / (10 * MS), 0, now / MS * 1000, now / MS * 2000)
        }
    }

    @Test
    fun measuresWhatTheProcessUsedInTheWindow() =
        runTest {
            val clock = clock()
            val config =
                BenchConfig(
                    scenario = "unary",
                    transport = "http3",
                    size = 64,
                    concurrency = 1,
                    durationSeconds = 0.1,
                    warmupSeconds = 0.05,
                )
            val process = BusyProcess(clock)

            val measured = measure(config, listOf(OperationLoop(Scripted(listOf(10)), clock)), clock, process)
            val json = summarize(config, measured, clock.unixMicros(measured.window.start))

            // Read at the start and the end of the window, and once the worker is done, after its
            // last call, which started before the end and finished at 150 ms.
            assertEquals(listOf(50L, 150L, 150L), process.reads)
            // Ten calls of 10 ms finish in [50, 150) ms, in 0.1 s of one core.
            assertTrue(
                json.endsWith(
                    ""","client_usage":{"user_s":0.1,"system_s":0.0,"cores":1.0,""" +
                        """"cpu_us_per_msg":10000.0,"rss_bytes":150000,"peak_rss_bytes":300000}}""",
                ),
                json,
            )
        }

    @Test
    fun aRunWithoutAReaderOrAReadingReportsNoUsage() =
        runTest {
            val clock = clock()
            val config = BenchConfig(scenario = "unary", transport = "http3", durationSeconds = 0.1, warmupSeconds = 0.0)
            val failing =
                object : UsageReader {
                    override val ticksPerSecond = 100L

                    override fun read(): UsageReading? = null
                }

            for (reader in listOf(null, failing)) {
                val measured = measure(config, listOf(OperationLoop(Scripted(listOf(10)), clock)), clock, reader)

                assertNull(measured.usage)
                assertTrue("client_usage" !in summarize(config, measured, 0))
            }
        }
}
