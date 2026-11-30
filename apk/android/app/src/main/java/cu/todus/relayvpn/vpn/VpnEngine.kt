package cu.todus.relayvpn.vpn

import android.net.VpnService
import android.os.ParcelFileDescriptor
import cu.todus.relayvpn.AppLog
import cu.todus.relayvpn.VpnStats
import cu.todus.relayvpn.mesh.MeshSettings
import cu.todus.relayvpn.mesh.SocksTunnelServer
import cu.todus.relayvpn.mesh.WebRtcMesh
import cu.todus.relayvpn.vpn.Ip
import java.io.FileInputStream
import java.io.FileOutputStream
import java.io.IOException
import kotlin.concurrent.thread

/**
 * Motor de la VPN MESH v3: establece la interfaz TUN (VpnService.Builder),
 * arranca el SOCKS5 local sobre el DataChannel del túnel y traduce todo el
 * tráfico IP del dispositivo hacia ese proxy:
 *
 *   apps → TUN → [pila TCP / túnel UDP] → SOCKS5 127.0.0.1:1080
 *        → tunnelproto → DataChannel "vpn" (MALLA, TURN forzado)
 *        → [ central = exit node ] → Internet
 *
 * El tráfico hacia toDus (XMPP + TURN) queda fuera de la VPN
 * (protect + propia app excluida), así que no hay bucle.
 */
class VpnEngine(
    private val service: VpnService,
    val settings: MeshSettings,
    val stats: VpnStats,
) {
    lateinit var mesh: WebRtcMesh
        private set
    lateinit var socksServer: SocksTunnelServer
        private set
    lateinit var tcp: TcpStack
        private set
    lateinit var udp: UdpTunnel
        private set

    val socksHost: String = "127.0.0.1"
    val socksPort: Int get() = settings.socksPort

    private var tun: ParcelFileDescriptor? = null
    private var tunInput: FileInputStream? = null
    private var tunOutput: FileOutputStream? = null
    private val writeLock = Any()

    @Volatile var running = false
        private set

    fun start() {
        // 1. Motor mesh (login → XMPP → TURN → GJOIN → PCs WebRTC).
        mesh = WebRtcMesh(service, settings, stats) { socket -> protect(socket) }
        socksServer = SocksTunnelServer(mesh, settings.socksPort, stats)

        // 2. Interfaz TUN.
        val builder = service.Builder()
        builder.setSession("ToDus VPN Malla")
        builder.setMtu(Ip.MTU)
        builder.addAddress("10.111.112.113", 24)
        builder.addRoute("0.0.0.0", 0)
        if (settings.ipv6Enabled) {
            builder.addAddress("fd00:111:112:113::1", 64)
            builder.addRoute("::", 0)
        }
        var dnsAdded = 0
        for (dns in settings.remoteDns) {
            val ip = parseIpBytes(dns) ?: continue
            if (ip.size == 16 && !settings.ipv6Enabled) continue
            builder.addDnsServer(dns)
            dnsAdded++
        }
        if (dnsAdded == 0) {
            builder.addDnsServer("8.8.8.8")
        }
        builder.setBlocking(true)
        builder.setMetered(false)
        // ─── Filtrado de apps ─────────────────────────────────────────────
        // addAllowed/addDisallowed son MUTUAMENTE EXCLUYENTES en el mismo
        // Builder: una sola rama (lista blanca o autoexclusión).
        if (settings.allowedApps.isNotEmpty()) {
            var added = 0
            for (pkg in settings.allowedApps) {
                if (pkg == service.packageName) continue
                try {
                    builder.addAllowedApplication(pkg)
                    added++
                } catch (e: android.content.pm.PackageManager.NameNotFoundException) {
                    AppLog.w("[vpn] app no instalada, se ignora: $pkg")
                } catch (e: Exception) {
                    AppLog.w("[vpn] app rechazada por el sistema: $pkg (${e.message})")
                }
            }
            AppLog.i("[vpn] filtrado: solo $added app(s) atraviesan la VPN (lista blanca)")
        } else {
            try {
                builder.addDisallowedApplication(service.packageName)
            } catch (e: android.content.pm.PackageManager.NameNotFoundException) {}
            AppLog.i("[vpn] sin filtrado: todo el tráfico del dispositivo (app propia excluida)")
        }

        val tunFd = try {
            builder.establish()
        } catch (e: Exception) {
            throw e
        } ?: throw IOException("No se pudo establecer la VPN (¿permiso revocado?)")
        tun = tunFd
        tunInput = FileInputStream(tunFd.fileDescriptor)
        tunOutput = FileOutputStream(tunFd.fileDescriptor)

        // 3. Pila TCP/UDP del TUN (habla SOCKS5 contra el local).
        tcp = TcpStack(this)
        udp = UdpTunnel(this)
        running = true
        stats.startedAt.set(System.currentTimeMillis())

        // 4. SOCKS local sobre el túnel + arranque del mesh.
        socksServer.start()
        mesh.start()

        thread(name = "tun-reader", isDaemon = true) { readLoop() }
        thread(name = "tun-timer", isDaemon = true) { timerLoop() }
    }

    /** Protege un socket para que su tráfico no regrese por el TUN (bucle). */
    fun protect(socket: java.net.Socket): Boolean =
        try { service.protect(socket) } catch (e: Exception) { false }

    private fun parseIpBytes(host: String): ByteArray? = try {
        java.net.InetAddress.getByName(host).address
    } catch (e: Exception) { null }

    // ---------------------------------------------------------------- lectura del TUN

    private fun readLoop() {
        val buffer = ByteArray(65575)
        val input = tunInput ?: return
        while (running) {
            val n = try {
                input.read(buffer)
            } catch (e: IOException) {
                break
            }
            if (n <= 0) continue
            stats.bytesUp.addAndGet(n.toLong())
            try {
                handlePacket(buffer, n)
            } catch (e: Exception) {
                AppLog.w("[tun] paquete: ${e.message}")
            }
        }
    }

    private fun handlePacket(buf: ByteArray, n: Int) {
        val ip = Ip.parseIp(buf, n) ?: return
        when (ip.proto) {
            Ip.PROTO_TCP -> {
                val tcpPacket = Ip.parseTcp(ip, buf)
                if (tcpPacket != null) {
                    tcp.onTcp(tcpPacket, buf)
                }
            }
            Ip.PROTO_UDP -> {
                val udpPacket = Ip.parseUdp(ip, buf)
                if (udpPacket != null) {
                    udp.onDevicePacket(udpPacket, buf)
                }
            }
            else -> stats.otherProtoDropped.incrementAndGet()
        }
    }

    // ---------------------------------------------------------------- escritura al TUN

    fun sendTcpSegment(
        ipv6: Boolean, srcIp: ByteArray, dstIp: ByteArray,
        sport: Int, dport: Int, seq: Long, ack: Long,
        flags: Int, window: Int, options: ByteArray?, payload: ByteArray?,
    ) {
        val packet = Ip.buildTcpPacket(ipv6, srcIp, dstIp, sport, dport, seq, ack, flags, window, options, payload)
        writePacket(packet)
    }

    fun emitUdpPacket(srcIp: ByteArray, srcPort: Int, dstIp: ByteArray, dstPort: Int, payload: ByteArray) {
        val packet = Ip.buildUdpPacket(srcIp.size == 16, srcIp, dstIp, srcPort, dstPort, payload)
        writePacket(packet)
    }

    /** RST para segmentos que no pertenecen a ninguna sesión. */
    fun sendRstFor(pkt: Ip.TcpPacket) {
        val seq = if (pkt.ackFlag) pkt.ack else 0L
        val ack = (pkt.seq + pkt.payloadLen +
            (if (pkt.syn) 1 else 0) + (if (pkt.fin) 1 else 0)) and 0xFFFFFFFFL
        val packet = Ip.buildTcpPacket(
            pkt.ip.ipv6, pkt.ip.dst, pkt.ip.src, pkt.dstPort, pkt.srcPort,
            seq, ack, Ip.RST or Ip.ACK, 0, null, null,
        )
        writePacket(packet)
    }

    fun writePacket(packet: ByteArray) {
        if (!running) return
        stats.bytesDown.addAndGet(packet.size.toLong())
        synchronized(writeLock) {
            try {
                tunOutput?.write(packet, 0, packet.size)
            } catch (e: IOException) {
                // TUN cerrado al detener la VPN.
            }
        }
    }

    // ---------------------------------------------------------------- temporizador

    private fun timerLoop() {
        while (running) {
            try {
                Thread.sleep(100)
            } catch (e: InterruptedException) {
                break
            }
            try {
                tcp.tick()
                udp.tick()
            } catch (e: Exception) {
                AppLog.w("[tun] temporizador: ${e.message}")
            }
        }
    }

    // ---------------------------------------------------------------- parada

    fun stop() {
        if (!running) {
            closeQuietly()
            return
        }
        running = false
        try { mesh.stop() } catch (e: Exception) {}
        try { socksServer.stop() } catch (e: Exception) {}
        try { tcp.closeAll() } catch (e: Exception) {}
        try { udp.stop() } catch (e: Exception) {}
        closeQuietly()
        AppLog.i("[*] VPN detenida")
    }

    private fun closeQuietly() {
        try { tunInput?.close() } catch (e: IOException) {}
        try { tunOutput?.close() } catch (e: IOException) {}
        try { tun?.close() } catch (e: IOException) {}
        tunInput = null
        tunOutput = null
        tun = null
    }
}
