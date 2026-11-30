package cu.todus.relayvpn.mesh

import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

/**
 * Equivalencia del framing binario Kotlin con internal/tunnelproto (Go):
 *   Frame: [type:1][stream_id:4 BE][len:2 BE][payload:N]
 */
class TunnelProtoTest {

    @Test
    fun `header exacto de OPEN`() {
        val f = TunnelProto.encodeOpen(7, "example.com:80")
        assertEquals(0.toByte(), f[0])
        assertEquals(7L, sidBE(f))
        assertEquals(14, lenBE(f))
        assertEquals("example.com:80", String(f.copyOfRange(7, f.size)))
        assertEquals(7 + 14, f.size)
    }

    @Test
    fun `header exacto de DATA`() {
        val f = TunnelProto.encodeData(0xDEADBEEFL, "hola".toByteArray())
        assertEquals(1.toByte(), f[0])
        assertEquals(0xDEADBEEFL, sidBE(f))
        assertEquals(4, lenBE(f))
        assertEquals(11, f.size)
    }

    @Test
    fun `PING y PONG van por stream 0`() {
        val ping = TunnelProto.encodePing()
        assertEquals(5.toByte(), ping[0])
        assertEquals(0L, sidBE(ping))
        assertEquals(0, lenBE(ping))
        assertEquals(7, ping.size)

        val pong = TunnelProto.encodePong()
        assertEquals(6.toByte(), pong[0])
        assertEquals(0L, sidBE(pong))
    }

    @Test
    fun `ERR lleva codigo y mensaje`() {
        val f = TunnelProto.encodeErr(9, TunnelProto.ERR_CONN_REFUSED, "refused")
        assertEquals(3.toByte(), f[0])
        assertEquals(9L, sidBE(f))
        assertEquals(1 + 7, lenBE(f))
        assertEquals(TunnelProto.ERR_CONN_REFUSED.toByte(), f[7])
        assertEquals("refused", String(f.copyOfRange(8, f.size)))
    }

    @Test
    fun `decode roundtrip con varios frames pegados`() {
        val a = TunnelProto.encodeOpen(1, "udp:8.8.8.8:53")
        val b = TunnelProto.encodeData(1, byteArrayOf(1, 2, 3, 4, 5))
        val c = TunnelProto.encodePing()
        val blob = a + b + c

        var off = 0
        val frames = ArrayList<TunnelProto.Frame>()
        while (off < blob.size) {
            val f = TunnelProto.decode(blob, off) ?: break
            frames.add(f)
            off += f.consumed
        }
        assertEquals(3, frames.size)
        assertEquals(TunnelProto.FRAME_OPEN, frames[0].type)
        assertEquals(1L, frames[0].streamId)
        assertEquals("udp:8.8.8.8:53", String(frames[0].payload))
        assertEquals(TunnelProto.FRAME_DATA, frames[1].type)
        assertArrayEquals(byteArrayOf(1, 2, 3, 4, 5), frames[1].payload)
        assertEquals(TunnelProto.FRAME_PING, frames[2].type)
        assertEquals(0L, frames[2].streamId)
        assertEquals(blob.size, off)
    }

    @Test
    fun `decode devuelve null si el frame esta incompleto`() {
        val f = TunnelProto.encodeData(5, ByteArray(100))
        assertNull(TunnelProto.decode(f, 0, 6))    // menos que la cabecera
        assertNull(TunnelProto.decode(f, 0, 50))   // payload truncado
        val g = TunnelProto.decode(f, 0, f.size)
        assertEquals(100, g!!.payload.size)
    }

    @Test
    fun `chunked respeta MaxPayload`() {
        val data = ByteArray(TunnelProto.MAX_PAYLOAD * 2 + 123)
        val chunks = TunnelProto.chunked(42, data)
        assertEquals(3, chunks.size)
        assertEquals(42L, TunnelProto.decode(chunks[0])!!.streamId)
        assertEquals(TunnelProto.MAX_PAYLOAD, chunks[0].size - 7)
        assertEquals(TunnelProto.MAX_PAYLOAD, chunks[1].size - 7)
        assertEquals(123, chunks[2].size - 7)
        val backList = chunks.flatMap { TunnelProto.decode(it)!!.payload.toList() }
        val back = ByteArray(backList.size) { backList[it] }
        assertEquals(data.size, back.size)
        assertArrayEquals(data, back)
    }

    private fun sidBE(f: ByteArray): Long =
        ((f[1].toLong() and 0xFF) shl 24) or ((f[2].toLong() and 0xFF) shl 16) or
                ((f[3].toLong() and 0xFF) shl 8) or (f[4].toLong() and 0xFF)

    private fun lenBE(f: ByteArray): Int =
        ((f[5].toInt() and 0xFF) shl 8) or (f[6].toInt() and 0xFF)
}
