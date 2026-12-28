package zip.trev.trevrpc

import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class MetadataTest {
    @Test
    fun `metadata is normalized immutable and accepts exact boundaries`() {
        val source = byteArrayOf(1, 2)
        val metadata = Metadata.of("Authorization" to source)
        source[0] = 9
        assertArrayEquals(byteArrayOf(1, 2), metadata["authorization"])
        val returned = checkNotNull(metadata["authorization"])
        returned[0] = 8
        assertArrayEquals(byteArrayOf(1, 2), metadata["authorization"])
        assertFalse(metadata.contains("Authorization"))

        Metadata.of("a".repeat(MAX_METADATA_KEY_LENGTH) to byteArrayOf())
        Metadata.of("value" to ByteArray(MAX_METADATA_VALUE_LENGTH))
        val exactTotal = Metadata.builder()
        listOf("a", "b", "c", "d", "e", "f", "g", "h").forEach {
            exactTotal.put(it, ByteArray(8191))
        }
        assertEquals(MAX_METADATA_TOTAL_SIZE, exactTotal.build().sumOf { it.key.length + it.value.size })
    }

    @Test
    fun `metadata rejects syntax count value and total violations`() {
        listOf("", "bad key", "trevrpc-timeout", "ümlaut").forEach { key ->
            assertInvalid { Metadata.of(key to byteArrayOf()) }
        }
        assertInvalid { Metadata.of("key" to ByteArray(MAX_METADATA_VALUE_LENGTH + 1)) }
        assertInvalid {
            val builder = Metadata.builder()
            repeat(MAX_METADATA_ENTRIES + 1) { builder.put("key-$it", byteArrayOf()) }
            builder.build()
        }
        assertInvalid {
            val builder = Metadata.builder()
            listOf("a", "b", "c", "d", "e", "f", "g", "h").forEach {
                builder.put(it, ByteArray(8191))
            }
            builder.put("i", byteArrayOf())
            builder.build()
        }
    }

    @Test
    fun `bearer metadata carries a b64token as bearer credentials`() {
        listOf("abc", "abc.DEF-123_~+/", "abc.DEF-123_~+/==", "a=", "a").forEach { token ->
            val metadata = Metadata.bearer(token)
            assertEquals(1, metadata.size)
            assertEquals("Bearer $token", metadata["authorization"]!!.decodeToString())
            assertEquals(Metadata.of("authorization" to "Bearer $token".encodeToByteArray()), metadata)
        }
    }

    @Test
    fun `bearer metadata rejects what is not a b64token`() {
        listOf("", "==", " token", "token ", "to ken", "token\n", "tökén", "١", "a=b", "a,b").forEach { token ->
            val error = assertThrows(TrevRpcException::class.java, { Metadata.bearer(token) }, token)
            assertEquals(Code.INVALID_ARGUMENT, error.status.code)
        }
    }

    @Test
    fun `kinds and all status values are stable`() {
        assertEquals(listOf(0, 1, 2, 3), RpcKind.entries.map(RpcKind::value))
        assertEquals((0u..16u).toList(), Code.entries.map(Code::value))
    }

    private fun assertInvalid(block: () -> Unit) {
        val error = assertThrows(TrevRpcException::class.java, block)
        assertEquals(Code.INVALID_ARGUMENT, error.status.code)
        assertTrue(error.status.message.startsWith("invalid metadata:"))
    }
}
