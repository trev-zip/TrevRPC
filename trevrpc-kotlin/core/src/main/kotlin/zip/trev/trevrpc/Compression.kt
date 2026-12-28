package zip.trev.trevrpc

/**
 * How a channel compresses messages, with zstd at [level]: 1 by default, and 0 means 1. [dictionaries]
 * are those that both peers hold; the server answers which it has, so a message whose dictionary it
 * lacks travels without.
 *
 * Methods whose schema sets `COMPRESSION_MESSAGE` or `COMPRESSION_STREAM` also compress without a
 * dictionary, and need no settings.
 */
class Compression(
    dictionaries: List<Dictionary> = emptyList(),
    val level: Int = 1,
) {
    val dictionaries: List<Dictionary> = dictionaries.toList()

    init {
        for (dictionary in this.dictionaries) {
            for (message in dictionary.messages) {
                require(message.isNotEmpty() && '\n' !in message) { "invalid message type \"$message\"" }
            }
        }
    }

    /** As the native library takes them: each one's data, and then its messages. */
    internal fun toArrays(): Array<ByteArray> =
        dictionaries
            .flatMap { listOf(it.bytes, it.messages.joinToString("\n").encodeToByteArray()) }
            .toTypedArray()
}

/**
 * A zstd dictionary, as `zstd --train` writes it, whose [data] starts with the Dictionary_ID that
 * identifies it to peers, which must never name different dictionaries. [messages] are the full names
 * of the message types it compresses, such as `example.v1.Position`. A message type may appear in one
 * dictionary only.
 */
class Dictionary(
    data: ByteArray,
    messages: List<String> = emptyList(),
) {
    internal val bytes = data.copyOf()

    val data: ByteArray
        get() = bytes.copyOf()

    val messages: List<String> = messages.toList()
}

/**
 * The default of [RpcChannelOptions.streamCompressionMemory], in bytes: enough for about 80 calls that
 * compress both directions with zstd and field compression.
 */
const val DEFAULT_STREAM_COMPRESSION_MEMORY: Long = 96L * 1024 * 1024
