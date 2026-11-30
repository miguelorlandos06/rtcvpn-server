package cu.todus.relayvpn.mesh

import cu.todus.relayvpn.AppLog
import cu.todus.relayvpn.VpnStats
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.io.InputStream
import java.io.OutputStream
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketAddress
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong
import kotlin.concurrent.thread

/**
 * SocksTunnelServer — SOCKS5 local (127.0.0.1:port) que traduce el tráfico
 * de la pila TUN (TcpStack/UdpTunnel) a flujos tunnelproto por el
 * DataChannel del túnel mesh (exit node = número central).
 *
 *   apps → TUN → TcpStack/UdpTunnel → SOCKS5 127.0.0.1:1080 → aquí
 *        → tunnelproto (OPEN/DATA/CLOSE) → DataChannel "vpn" → central → Internet
 *
 * Soporta exactamente lo que la pila TUN pide:
 *   · CONNECT con ATYP 1 (IPv4) y 4 (IPv6)
 *   · UDP ASSOCIATE con datagramas envueltos en cabecera SOCKS5
 *     (RSV/FRAG/ATYP/dst/puerto), demultiplexados por destino.
 *
 * Protocolo con el exit node (igual que el túnel 1:1 verificado):
 *   OPEN "host:port" (TCP) o "udp:host:port" (UDP) → OPENED → DATA* → CLOSE.
 *   En UDP cada frame DATA lleva EXACTAMENTE un datagrama.
 */
class SocksTunnelServer(
    private val mesh: WebRtcMesh,
    private val port: Int,
    private val stats: VpnStats,
) {
    @Volatile private var server: ServerSocket? = null
    @Volatile private var stopped = false

    /** Espera de OPENED/ERR por sid (TCP y UDP). */
    private class Pending(
        @Volatile var opened: Boolean = false,
        @Volatile var failed: Boolean = false,
        @Volatile var errMsg: String? = null,
    )

    /** Bajada TCP por sid: frames DATA → socket del cliente SOCKS. */
    private class TcpDown(val client: Socket, val output: OutputStream) {
        @Volatile var dead = false
    }

    /** Flujo UDP por "host:port": un stream tunnelproto + destino de vuelta. */
    private class UdpFlow(
        val sid: Long,
        val host: String,
        val port: Int,
        val relay: DatagramSocket,
        @Volatile var lastSeen: Long,
        @Volatile var clientAddr: SocketAddress? = null,
    )

    private val pending = ConcurrentHashMap<Long, Pending>()
    private val tcpDowns = ConcurrentHashMap<Long, TcpDown>()
    private val udpFlows = ConcurrentHashMap<String, UdpFlow>()
    private val sidCounter = AtomicLong(1)
    private val sessionId = AtomicLong(0)

    // ---------------------------------------------------------------- arranque

    fun start() {
        stopped = false
        server = ServerSocket().apply {
            reuseAddress = true
            bind(InetSocketAddress("127.0.0.1", port))
        }
        AppLog.i("[socks] SOCKS5 local escuchando en 127.0.0.1:$port")

        // Consumir los frames que llegan del túnel.
        mesh.onTunnelFrame = { f -> handleTunnelFrame(f) }

        thread(name = "socks-accept", isDaemon = true) {
            while (!stopped) {
                val client = try {
                    server?.accept() ?: break
                } catch (e: Exception) {
                    if (stopped) break
                    continue
                }
                val id = sessionId.incrementAndGet()
                thread(name = "socks-$id", isDaemon = true) { serve(client) }
            }
        }

        // Cierre de flujos UDP inactivos (90 s), igual que el exit node.
        thread(name = "socks-udp-gc", isDaemon = true) {
            while (!stopped) {
                Thread.sleep(30000)
                val now = System.currentTimeMillis()
                for ((k, flow) in udpFlows) {
                    if (now - flow.lastSeen > 90000) {
                        udpFlows.remove(k)
                        mesh.closeStream(flow.sid)
                    }
                }
            }
        }
    }

    fun stop() {
        stopped = true
        mesh.onTunnelFrame = null
        try { server?.close() } catch (e: Exception) {}
        for ((_, f) in udpFlows) mesh.closeStream(f.sid)
        udpFlows.clear()
        for ((_, d) in tcpDowns) { try { d.client.close() } catch (e: Exception) {} }
        tcpDowns.clear()
        pending.clear()
        AppLog.i("[socks] SOCKS5 local detenido")
    }

    // ---------------------------------------------------------------- frames del túnel

    private fun handleTunnelFrame(f: TunnelProto.Frame) {
        when (f.type) {
            TunnelProto.FRAME_OPENED -> {
                pending[f.streamId]?.let { it.opened = true; it.failed = false }
            }
            TunnelProto.FRAME_ERR -> {
                val code = if (f.payload.isNotEmpty()) f.payload[0] else TunnelProto.ERR_GENERAL
                pending[f.streamId]?.let { it.failed = true; it.errMsg = "err $code" }
                tcpDowns.remove(f.streamId)?.let { d ->
                    d.dead = true
                    try { d.client.close() } catch (e: Exception) {}
                }
            }
            TunnelProto.FRAME_CLOSE -> {
                pending[f.streamId]?.let { it.failed = true; it.errMsg = "cerrado por el exit node" }
                tcpDowns.remove(f.streamId)?.let { d ->
                    d.dead = true
                    try { d.client.close() } catch (e: Exception) {}
                }
                udpFlows.entries.removeIf { it.value.sid == f.streamId }
            }
            TunnelProto.FRAME_DATA -> {
                // TCP: entregar al pipe de bajada.
                val down = tcpDowns[f.streamId]
                if (down != null) {
                    stats.bytesDown.addAndGet(f.payload.size.toLong())
                    try {
                        down.output.write(f.payload)
                        down.output.flush()
                    } catch (e: Exception) {
                        down.dead = true
                        mesh.closeStream(f.streamId)
                        tcpDowns.remove(f.streamId)
                        try { down.client.close() } catch (ex: Exception) {}
                    }
                    return
                }
                // UDP: un datagrama por frame.
                val entry = udpFlows.entries.firstOrNull { it.value.sid == f.streamId } ?: return
                val flow = entry.value
                flow.lastSeen = System.currentTimeMillis()
                stats.bytesDown.addAndGet(f.payload.size.toLong())
                deliverUdp(flow, f.payload)
            }
            else -> {}
        }
    }

    // ---------------------------------------------------------------- sesión SOCKS

    private fun serve(client: Socket) {
        try {
            client.tcpNoDelay = true
            val input = client.getInputStream()
            val output = client.getOutputStream()

            // Saludo: [0x05, 0x01, 0x00] → [0x05, 0x00]
            val hello = readExactly(input, 3)
            if (hello[0] != 0x05.toByte()) throw IOException("no es SOCKS5")
            output.write(byteArrayOf(0x05, 0x00))
            output.flush()

            val head = readExactly(input, 4)
            if (head[0] != 0x05.toByte()) throw IOException("versión SOCKS inválida")
            val cmd = head[1].toInt() and 0xFF
            val atyp = head[3].toInt() and 0xFF
            val dstAddr: ByteArray = when (atyp) {
                1 -> readExactly(input, 4)
                4 -> readExactly(input, 16)
                3 -> {
                    val len = readExactly(input, 1)[0].toInt() and 0xFF
                    readExactly(input, len)
                }
                else -> throw IOException("ATYP $atyp no soportado")
            }
            val portBytes = readExactly(input, 2)
            val dstPort = ((portBytes[0].toInt() and 0xFF) shl 8) or (portBytes[1].toInt() and 0xFF)

            when (cmd) {
                0x01 -> serveConnect(client, input, output, atyp, dstAddr, dstPort)
                0x03 -> serveUdpAssociate(client)
                else -> {
                    output.write(byteArrayOf(0x05, 0x07, 0x00, 0x01, 0, 0, 0, 0, 0, 0))
                    output.flush()
                }
            }
        } catch (e: Exception) {
            AppLog.d("[socks] sesión: ${e.message}")
        } finally {
            try { client.close() } catch (e: Exception) {}
        }
    }

    /** CONNECT → flujo TCP tunnelproto. */
    private fun serveConnect(
        client: Socket,
        input: InputStream,
        output: OutputStream,
        atyp: Int,
        dstAddr: ByteArray,
        dstPort: Int,
    ) {
        val host = when (atyp) {
            3 -> String(dstAddr, Charsets.UTF_8)
            else -> InetAddress.getByAddress(dstAddr).hostAddress ?: return refuse(output)
        }
        val target = "$host:$dstPort"
        val sid = sidCounter.incrementAndGet()
        val p = Pending()
        pending[sid] = p

        mesh.openStream(sid, target)
        stats.socksConnects.incrementAndGet()

        // Esperar OPENED (máx 20 s).
        val deadline = System.currentTimeMillis() + 20000
        while (!p.opened && !p.failed && System.currentTimeMillis() < deadline) Thread.sleep(20)
        pending.remove(sid)
        if (!p.opened) {
            AppLog.w("[socks] CONNECT rechazado por el exit node: $target (${p.errMsg})")
            refuse(output)
            return
        }
        output.write(byteArrayOf(0x05, 0x00, 0x00, 0x01, 0, 0, 0, 0, 0, 0))
        output.flush()
        AppLog.d("[socks] CONNECT OK: $target (sid=$sid)")

        val down = TcpDown(client, output)
        tcpDowns[sid] = down

        // Subida: cliente → túnel (este hilo; al EOF notificamos CLOSE).
        try {
            val buf = ByteArray(16384)
            while (!down.dead) {
                val n = input.read(buf)
                if (n < 0) break
                if (n > 0) {
                    stats.bytesUp.addAndGet(n.toLong())
                    if (!mesh.streamData(sid, buf.copyOf(n))) break
                }
            }
        } catch (e: Exception) { /* cliente cerró */ }
        tcpDowns.remove(sid)
        mesh.closeStream(sid)
        try { client.close() } catch (e: Exception) {}
    }

    /** UDP ASSOCIATE → flujos "udp:host:port" tunnelproto por destino. */
    private fun serveUdpAssociate(client: Socket) {
        val output = client.getOutputStream()
        val relay = DatagramSocket(InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0))
        relay.soTimeout = 500
        val relayPort = relay.localPort

        // Responder la dirección del relay (127.0.0.1:puerto).
        output.write(byteArrayOf(0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1,
            (relayPort shr 8).toByte(), relayPort.toByte()))
        output.flush()
        stats.udpAssociations.incrementAndGet()

        // Bomba UDP: datagramas del dispositivo → flujos tunnelproto.
        thread(name = "socks-udp", isDaemon = true) {
            val buf = ByteArray(65535)
            try {
                while (!stopped && !client.isClosed) {
                    val pkt = DatagramPacket(buf, buf.size)
                    try {
                        relay.receive(pkt)
                    } catch (e: java.net.SocketTimeoutException) {
                        continue
                    }
                    if (pkt.length <= 0) continue
                    val clientAddr = pkt.socketAddress
                    val data = pkt.data.copyOfRange(pkt.offset, pkt.offset + pkt.length)
                    // Cabecera SOCKS5 UDP: RSV(2) FRAG(1) ATYP(1) DST.ADDR DST.PORT
                    if (data.size < 4 || data[0] != 0.toByte() || data[1] != 0.toByte()) continue
                    val uatyp = data[2].toInt() and 0xFF
                    var idx = 3
                    val host: String = when (uatyp) {
                        1 -> {
                            if (idx + 4 > data.size) continue
                            val ip = data.copyOfRange(idx, idx + 4); idx += 4
                            InetAddress.getByAddress(ip).hostAddress ?: continue
                        }
                        4 -> {
                            if (idx + 16 > data.size) continue
                            val ip = data.copyOfRange(idx, idx + 16); idx += 16
                            InetAddress.getByAddress(ip).hostAddress ?: continue
                        }
                        3 -> {
                            val len = data[idx].toInt() and 0xFF; idx += 1
                            if (idx + len > data.size) continue
                            String(data.copyOfRange(idx, idx + len), Charsets.UTF_8).also { idx += len }
                        }
                        else -> continue
                    }
                    if (idx + 2 > data.size) continue
                    val uport = ((data[idx].toInt() and 0xFF) shl 8) or (data[idx + 1].toInt() and 0xFF)
                    val payload = data.copyOfRange(idx + 2, data.size)
                    if (payload.isEmpty()) continue
                    val key = "$host:$uport"

                    val flow = udpFlows.getOrPut(key) {
                        val sid = sidCounter.incrementAndGet()
                        val pend = Pending()
                        pending[sid] = pend
                        mesh.openStream(sid, "udp:$host:$uport")
                        AppLog.d("[socks] flujo UDP → $key (sid=$sid)")
                        UdpFlow(sid, host, uport, relay, System.currentTimeMillis())
                    }
                    flow.lastSeen = System.currentTimeMillis()
                    flow.clientAddr = clientAddr
                    stats.bytesUp.addAndGet(payload.size.toLong())
                    mesh.streamData(flow.sid, payload)
                }
            } catch (e: Exception) {
                if (!stopped) AppLog.w("[socks] UDP: ${e.message}")
            }
        }

        // Detectar el cierre del control TCP → liberar flujos y relay.
        thread(name = "socks-udp-watch", isDaemon = true) {
            try {
                val b = ByteArray(16)
                while (client.inputStream.read(b) >= 0) { /* mientras el control viva */ }
            } catch (e: Exception) {}
            relay.close()
            for ((_, f) in udpFlows) mesh.closeStream(f.sid)
            udpFlows.clear()
        }
    }

    /**
     * Entrega un datagrama recibido del túnel al socket de la pila TUN:
     * se envuelve con la cabecera SOCKS5 (origen remoto = host:port del
     * flujo) y va al último cliente que escribió a ese destino.
     */
    private fun deliverUdp(flow: UdpFlow, payload: ByteArray) {
        val addr = flow.clientAddr ?: return
        val wrapped = ByteArrayOutputStream()
        wrapped.write(byteArrayOf(0, 0, 0, 1, 0, 0, 0, 0, 0, 0)) // RSV FRAG ATYP 0.0.0.0:0
        wrapped.write(payload)
        try {
            flow.relay.send(DatagramPacket(wrapped.toByteArray(), wrapped.size(), addr))
        } catch (e: Exception) {
            AppLog.d("[socks] entrega UDP: ${e.message}")
        }
    }

    private fun refuse(output: OutputStream) {
        try {
            output.write(byteArrayOf(0x05, 0x01, 0x00, 0x01, 0, 0, 0, 0, 0, 0))
            output.flush()
        } catch (e: Exception) {}
    }

    private fun readExactly(input: InputStream, count: Int): ByteArray {
        val out = ByteArray(count)
        var read = 0
        while (read < count) {
            val n = input.read(out, read, count - read)
            if (n < 0) throw IOException("EOF del cliente SOCKS")
            read += n
        }
        return out
    }
}
