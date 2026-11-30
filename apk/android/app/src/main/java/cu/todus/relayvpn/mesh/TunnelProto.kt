package cu.todus.relayvpn.mesh

/**
 * TunnelProto — protocolo de framing binario sobre el DataChannel.
 * Espejo EXACTO de internal/tunnelproto del rtcvpn-server (Go):
 *
 *   Frame: [type:1][stream_id:4 BE][len:2 BE][payload:N]
 *
 *   OPEN    0  APK → exit node: abrir flujo "host:port" (TCP) o "udp:host:port" (UDP)
 *   DATA    1  payload del flujo (en UDP: un datagrama completo por frame)
 *   CLOSE   2  cerrar flujo
 *   ERR     3  [code:1][mensaje] — fallo abriendo el flujo
 *   OPENED  4  el flujo quedó abierto
 *   PING    5  keepalive del túnel (stream 0)
 *   PONG    6  respuesta del keepalive
 */
object TunnelProto {
    const val FRAME_OPEN: Byte = 0
    const val FRAME_DATA: Byte = 1
    const val FRAME_CLOSE: Byte = 2
    const val FRAME_ERR: Byte = 3
    const val FRAME_OPENED: Byte = 4
    const val FRAME_PING: Byte = 5
    const val FRAME_PONG: Byte = 6

    const val CTRL_STREAM_ID = 0L
    const val MAX_PAYLOAD = 16384
    const val HEADER_LEN = 7

    const val ERR_GENERAL: Byte = 1
    const val ERR_HOST_UNREACHABLE: Byte = 2
    const val ERR_CONN_REFUSED: Byte = 3
    const val ERR_CONN_TIMEOUT: Byte = 4

    class Frame(val type: Byte, val streamId: Long, val payload: ByteArray, val consumed: Int)

    /** Codifica un frame completo. */
    fun encode(ftype: Byte, streamId: Long, payload: ByteArray): ByteArray {
        val n = payload.size.coerceAtMost(0xFFFF)
        val out = ByteArray(HEADER_LEN + n)
        out[0] = ftype
        out[1] = (streamId ushr 24).toByte()
        out[2] = (streamId ushr 16).toByte()
        out[3] = (streamId ushr 8).toByte()
        out[4] = streamId.toByte()
        out[5] = (n ushr 8).toByte()
        out[6] = n.toByte()
        if (n > 0) System.arraycopy(payload, 0, out, HEADER_LEN, n)
        return out
    }

    fun encodeOpen(sid: Long, hostPort: String) = encode(FRAME_OPEN, sid, hostPort.toByteArray(Charsets.UTF_8))
    fun encodeData(sid: Long, data: ByteArray) = encode(FRAME_DATA, sid, data)
    fun encodeClose(sid: Long) = encode(FRAME_CLOSE, sid, ByteArray(0))
    fun encodeOpened(sid: Long) = encode(FRAME_OPENED, sid, ByteArray(0))
    fun encodeErr(sid: Long, code: Byte, msg: String): ByteArray {
        val m = msg.toByteArray(Charsets.UTF_8)
        val p = ByteArray(1 + m.size)
        p[0] = code
        System.arraycopy(m, 0, p, 1, m.size)
        return encode(FRAME_ERR, sid, p)
    }
    fun encodePing() = encode(FRAME_PING, CTRL_STREAM_ID, ByteArray(0))
    fun encodePong() = encode(FRAME_PONG, CTRL_STREAM_ID, ByteArray(0))

    /** Decodifica el primer frame del buffer (o null si incompleto). */
    fun decode(buf: ByteArray, off: Int = 0, len: Int = buf.size - off): Frame? {
        if (len < HEADER_LEN) return null
        val plen = ((buf[off + 5].toInt() and 0xFF) shl 8) or (buf[off + 6].toInt() and 0xFF)
        if (len < HEADER_LEN + plen) return null
        val sid = ((buf[off + 1].toLong() and 0xFF) shl 24) or
                ((buf[off + 2].toLong() and 0xFF) shl 16) or
                ((buf[off + 3].toLong() and 0xFF) shl 8) or
                (buf[off + 4].toLong() and 0xFF)
        val payload = if (plen > 0) buf.copyOfRange(off + HEADER_LEN, off + HEADER_LEN + plen) else ByteArray(0)
        return Frame(buf[off], sid, payload, HEADER_LEN + plen)
    }

    /** Divide un payload grande en frames DATA <= MAX_PAYLOAD. */
    fun chunked(sid: Long, data: ByteArray): List<ByteArray> {
        if (data.isEmpty()) return listOf(encodeData(sid, ByteArray(0)))
        val frames = ArrayList<ByteArray>()
        var start = 0
        while (start < data.size) {
            val end = (start + MAX_PAYLOAD).coerceAtMost(data.size)
            frames.add(encodeData(sid, data.copyOfRange(start, end)))
            start = end
        }
        return frames
    }
}
