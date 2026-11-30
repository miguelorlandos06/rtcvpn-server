package cu.todus.relayvpn

import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

/**
 * Contadores en vivo del servicio VPN mesh.
 *
 *   apps → TUN → TcpStack/UdpTunnel → SOCKS5 → tunnelproto → DataChannel
 *          (exit node = número central) → Internet
 */
class VpnStats {
    val startedAt = AtomicLong(0)
    val bytesUp = AtomicLong(0)      // teléfono -> TUN (subida del dispositivo)
    val bytesDown = AtomicLong(0)    // TUN -> teléfono (bajada hacia el dispositivo)
    val tcpSessionsActive = AtomicInteger(0)
    val tcpSessionsTotal = AtomicInteger(0)
    val udpDatagramsOut = AtomicLong(0)
    val udpDatagramsIn = AtomicLong(0)
    val tcpSegmentsDropped = AtomicLong(0)
    val udpOversizeDropped = AtomicLong(0)
    val otherProtoDropped = AtomicLong(0)

    // ─── Malla v3 ──────────────────────────────────────────────────────────
    @Volatile var authMethod: String = ""         // "phone+password" | "solo-número"
    @Volatile var centralNumber: String = ""      // número central (5351430352)
    @Volatile var tunnelOpenAt: Long = 0          // ts de apertura del túnel
    val tunnelOffers = AtomicLong(0)              // re-ofertas del túnel al central
    val peerOffers = AtomicLong(0)                // MOFFERs a pares (yo offerer)
    val peerAnswers = AtomicLong(0)               // MANSWERs a pares (yo answerer)
    val peerChats = AtomicLong(0)                 // saludos mesh recibidos de pares
    val pongsRx = AtomicLong(0)                   // PONGs del exit node
    val bytesTunnelTx = AtomicLong(0)             // bytes enviados por el DataChannel
    val bytesTunnelRx = AtomicLong(0)             // bytes recibidos por el DataChannel
    val socksConnects = AtomicLong(0)             // CONNECT atendidos por el SOCKS local
    val udpAssociations = AtomicLong(0)           // UDP ASSOCIATE atendidos
    val sessionsRejectedByLimit = AtomicLong(0)   // sesiones rechazadas por el tope de la pila TCP

    fun uptimeMillis(): Long {
        val start = startedAt.get()
        return if (start == 0L) 0L else System.currentTimeMillis() - start
    }

    fun tunnelUptimeMillis(): Long {
        val start = tunnelOpenAt
        return if (start == 0L) 0L else System.currentTimeMillis() - start
    }
}
