package zip.trev.trevrpc.interop.bench

import java.io.File
import java.io.IOException
import kotlin.math.roundToLong

/**
 * What the app's process had used at an instant: its user and system CPU time, in clock ticks,
 * its resident set and its peak resident set (`VmHWM`), in bytes, each as `/proc/self` says.
 */
data class UsageReading(
    val userTicks: Long,
    val systemTicks: Long,
    val rssBytes: Long,
    val peakRssBytes: Long,
)

/** Reads what the app's process has used, or null where it cannot, in [ticksPerSecond]. */
interface UsageReader {
    val ticksPerSecond: Long

    fun read(): UsageReading?
}

/**
 * Reads `/proc/self/stat` and `/proc/self/status`, which an app may always read for itself.
 * `stat` counts CPU time in clock ticks of [ticksPerSecond] and the resident set in pages of
 * [pageBytes], which `Os.sysconf` gives on the device.
 */
class ProcSelfReader(
    override val ticksPerSecond: Long,
    private val pageBytes: Long,
    private val proc: File = File("/proc/self"),
) : UsageReader {
    override fun read(): UsageReading? =
        try {
            parseUsage(File(proc, "stat").readText(), File(proc, "status").readText(), pageBytes)
        } catch (_: IOException) {
            null
        }
}

/**
 * The reading in a process's `stat` and `status` texts: user and system time from the 14th and
 * 15th fields of `stat` and the resident set from its 24th, in pages of [pageBytes], and the peak
 * resident set from `status`'s `VmHWM` line, in kB. Null when either text lacks them.
 */
fun parseUsage(
    stat: String,
    status: String,
    pageBytes: Long,
): UsageReading? {
    // The command name, in parentheses, may hold spaces and parentheses itself: the fields after
    // it start after the last one, from the 3rd, the state.
    val fields = stat.substring(stat.lastIndexOf(')') + 1).trim().split(' ')
    val peakKilobytes =
        status
            .lineSequence()
            .firstOrNull { it.startsWith("VmHWM:") }
            ?.split(Regex("\\s+"))
            ?.getOrNull(1)
            ?.toLongOrNull()
    return UsageReading(
        userTicks = fields.getOrNull(11)?.toLongOrNull() ?: return null,
        systemTicks = fields.getOrNull(12)?.toLongOrNull() ?: return null,
        rssBytes = (fields.getOrNull(21)?.toLongOrNull() ?: return null) * pageBytes,
        peakRssBytes = (peakKilobytes ?: return null) * 1024,
    )
}

/**
 * The app's readings at the start and at the end of the window, and after the run, in [ticks]
 * per second, from which [summarize] reports the result's `client_usage`.
 */
class UsageWindow(
    val start: UsageReading,
    val end: UsageReading,
    val after: UsageReading,
    val ticks: Long,
)

/**
 * The result's `client_usage`, in the shape bench/usage.py gives a client the runner measures:
 * the CPU time the app's process used in the window of [seconds], in user space and in the
 * kernel, in seconds, the share of one core it kept busy, the CPU time per message of
 * [messages], in microseconds, if any moved, its resident set at the end of the window, and its
 * peak resident set over the run, in bytes.
 */
fun clientUsage(
    usage: UsageWindow,
    seconds: Double,
    messages: Long,
): JsonObject {
    val user = (usage.end.userTicks - usage.start.userTicks).toDouble() / usage.ticks
    val system = (usage.end.systemTicks - usage.start.systemTicks).toDouble() / usage.ticks
    val json =
        JsonObject()
            .put("user_s", thousandths(user))
            .put("system_s", thousandths(system))
            .put("cores", thousandths((user + system) / seconds))
    if (messages > 0) json.put("cpu_us_per_msg", thousandths((user + system) / messages * 1e6))
    return json
        .put("rss_bytes", usage.end.rssBytes)
        .put("peak_rss_bytes", usage.after.peakRssBytes)
}

/** Rounds to three decimals, as bench/usage.py does. */
private fun thousandths(value: Double): Double = (value * 1000).roundToLong() / 1000.0
