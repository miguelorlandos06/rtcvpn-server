package cu.todus.relayvpn.mesh

import android.content.Context
import cu.todus.relayvpn.AppLog
import cu.todus.relayvpn.VpnStats
import org.json.JSONArray
import org.json.JSONObject
import org.webrtc.DataChannel
import org.webrtc.IceCandidate
import org.webrtc.MediaConstraints
import org.webrtc.MediaStream
import org.webrtc.PeerConnection
import org.webrtc.PeerConnectionFactory
import org.webrtc.SdpObserver
import org.webrtc.SessionDescription
import java.net.Socket
import java.nio.ByteBuffer
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import kotlin.concurrent.thread

/**
 * WebRtcMesh — motor de la VPN sobre la MALLA v3 de llamadas grupales de toDus.
 *
 *                          ┌────────────────────────────────────────┐
 *                          │  SALA "vpn" (creada por el SERVIDOR)   │
 *                          │  número central: 5351430352            │
 *                          └────────────────────────────────────────┘
 *
 *   esta APK ◄── MALLA (TURN) ──► otras APKs     DataChannels "mesh"
 *        └──────────── MALLA (TURN) ──────────────┘
 *                          │
 *                          ▼
 *                   [ central = exit node ]  DataChannel "vpn" = túnel
 *
 * Flujo (idéntico al gclient verificado contra producción):
 *   1. login (phone+password → fallback solo-número) → XMPP → TURN propios.
 *   2. GJOIN:sala:teléfono contra el central (con reintentos).
 *   3. GWELCOME → pares actuales.
 *   4. PC túnel al central: la APK SIEMPRE es offerer → MOFFER/MANSWER.
 *   5. PC con cada par: offerer = teléfono MENOR (regla anti-glare).
 *   6. Latido GJOIN cada 60 s; watchdogs reintegran pares caídos.
 *
 * TURN FORZADO en todas las PCs (iceTransportsType = RELAY): como el túnel
 * 1:1 original, solo se necesitan conexiones SALIENTES (XMPP + TURN), sin
 * IP pública ni puertos de entrada.
 */
class WebRtcMesh(
    private val context: Context,
    private val settings: MeshSettings,
    private val stats: VpnStats,
    private val protect: ((Socket) -> Boolean)? = null,
) {
    companion object {
        const val STATE_STOPPED = "detenida"
        const val STATE_LOGIN = "autenticando"
        const val STATE_XMPP = "conectando a toDus"
        const val STATE_JOINING = "uniéndose a la sala"
        const val STATE_TUNNEL = "negociando el túnel"
        const val STATE_ACTIVE = "activa"
        const val STATE_ERROR = "error"

        @Volatile private var factoryReady = false
    }

    // ---------------------------------------------------------------- estado

    @Volatile var state: String = STATE_STOPPED
        private set
    @Volatile var lastError: String? = null
        private set

    /** Info de un par de la malla (para la UI). */
    class PeerInfo(
        val phone: String,
        @Volatile var dcOpen: Boolean = false,
        @Volatile var bytesRx: Long = 0,
        @Volatile var bytesTx: Long = 0,
        @Volatile var iAmOfferer: Boolean = false,
    )

    private val peers = LinkedHashMap<String, PeerInfo>()
    private val peerConns = HashMap<String, PeerConnection>()
    private val peerDcs = HashMap<String, DataChannel>()
    private val lastRetry = HashMap<String, Long>()

    /** Par central (exit node). */
    @Volatile var tunnelOpen: Boolean = false
        private set
    @Volatile var tunnelPongs: Long = 0
        private set
    @Volatile var phone: String = ""
        private set
    @Volatile var room: String = ""
        private set

    private val stopped = AtomicBoolean(false)
    @Volatile private var xmpp: TodusXmpp? = null
    @Volatile private var turn: TodusXmpp.TurnCreds? = null
    @Volatile private var tunnelPc: PeerConnection? = null
    @Volatile private var tunnelDc: DataChannel? = null
    private val sendLock = Object()
    private val dcLock = Object()

    // Callbacks para el consumidor del túnel (SocksTunnelServer):
    var onTunnelFrame: ((TunnelProto.Frame) -> Unit)? = null
    var onTunnelOpened: (() -> Unit)? = null
    var onTunnelClosed: (() -> Unit)? = null
    var onPeersChanged: (() -> Unit)? = null

    // ---------------------------------------------------------------- ciclo de vida

    fun start() {
        if (stopped.get()) return
        thread(name = "mesh-start", isDaemon = true) {
            var attempt = 0
            while (!stopped.get()) {
                attempt++
                try {
                    connectOnce()
                    return@thread // connectOnce solo vuelve al detener o morir la sesión
                } catch (e: Exception) {
                    if (stopped.get()) return@thread
                    lastError = e.message ?: e.javaClass.simpleName
                    state = STATE_ERROR
                    AppLog.w("[mesh] ciclo de conexión falló (intento $attempt): $lastError")
                    if (attempt >= 5) {
                        AppLog.w("[mesh] enfriando 60 s antes del siguiente ciclo")
                        Thread.sleep(60000)
                        attempt = 0
                    } else {
                        Thread.sleep((3000L * attempt).coerceAtMost(15000))
                    }
                }
            }
        }
    }

    fun stop() {
        stopped.set(true)
        try {
            xmpp?.sendMessage(TodusAuth.buildJid(settings.central), "MLEFT:${settings.room}:$phone")
        } catch (e: Exception) {}
        try { xmpp?.close() } catch (e: Exception) {}
        closeTunnel()
        synchronized(dcLock) {
            for ((_, pc) in peerConns) pc.dispose()
            peerConns.clear()
            peerDcs.clear()
        }
        state = STATE_STOPPED
        AppLog.i("[mesh] detenido")
    }

    /** Una sesión completa; vuelve solo cuando muere la sesión XMPP. */
    private fun connectOnce() {
        ensureFactory()
        phone = TodusAuth.normalizePhone(settings.phone)
        room = settings.room

        // 1. Login (token con phone+password, fallback solo-número).
        state = STATE_LOGIN
        val auth = TodusAuth.login(phone, settings.password)
        stats.authMethod = auth.method
        stats.centralNumber = settings.central

        // 2. XMPP + TURN.
        state = STATE_XMPP
        val x = TodusXmpp.connect(phone, auth.jwt, protect)
        xmpp = x
        turn = x.fetchTurnCreds()

        // 3. GJOIN con reintentos (toDus puede enrutar ambiguo si el número
        //    tiene la app oficial abierta en otro dispositivo).
        state = STATE_JOINING
        val centralJid = TodusAuth.buildJid(settings.central)
        val peersList = ArrayList<String>()
        var joined = false
        for (intento in 1..3) {
            x.sendMessage(centralJid, "GJOIN:$room:$phone")
            val deadline = System.currentTimeMillis() + 30000
            while (System.currentTimeMillis() < deadline && !joined && !stopped.get()) {
                val (msg, alive) = x.recvMessage(500)
                if (!alive) throw RuntimeException("sesión XMPP murió esperando GWELCOME")
                val m = msg ?: continue
                if (m.startsWith("GWELCOME:")) {
                    val wel = JSONObject(m.removePrefix("GWELCOME:"))
                    val arr = wel.optJSONArray("peers") ?: JSONArray()
                    for (i in 0 until arr.length()) peersList.add(arr.getString(i))
                    joined = true
                } else {
                    handleSignaling(m)
                }
            }
            if (joined || stopped.get()) break
            AppLog.w("[mesh] GWELCOME no llegó; reintentando GJOIN (intento $intento)")
        }
        if (!joined && !stopped.get()) {
            throw RuntimeException("GJOIN: no llegó GWELCOME tras 3 intentos")
        }
        AppLog.i("[mesh] en la sala '$room' (${peersList.size} pares ya presentes)")

        // 4. Túnel contra el central (exit node).
        state = STATE_TUNNEL
        offerTunnel()

        // 5. Malla con los pares presentes.
        for (p in peersList) ensurePeer(p)

        // 6. Bucle de señalización + latidos. Vuelve solo si la sesión muere.
        var lastBeat = System.currentTimeMillis()
        var lastPing = System.currentTimeMillis()
        while (!stopped.get() && !x.isClosed()) {
            val (msg, alive) = x.recvMessage(1000)
            if (!alive) break
            val m = msg
            if (m == null) {
                if (System.currentTimeMillis() - lastBeat > 60000) {
                    lastBeat = System.currentTimeMillis()
                    try { x.sendMessage(centralJid, "GJOIN:$room:$phone") } catch (e: Exception) {}
                }
                if (tunnelOpen && System.currentTimeMillis() - lastPing > 30000) {
                    lastPing = System.currentTimeMillis()
                    sendToTunnel(TunnelProto.encodePing())
                }
                // Chat mesh de mantenimiento (mantiene los DC de pares vivos).
                if (System.currentTimeMillis() - lastBeat > 30000) {
                    sendMeshChat()
                }
                retryDeadOfferers()
                continue
            }
            handleSignaling(m)

            if (System.currentTimeMillis() - lastBeat > 60000) {
                lastBeat = System.currentTimeMillis()
                try { x.sendMessage(centralJid, "GJOIN:$room:$phone") } catch (e: Exception) {}
            }
            if (tunnelOpen && System.currentTimeMillis() - lastPing > 30000) {
                lastPing = System.currentTimeMillis()
                sendToTunnel(TunnelProto.encodePing())
            }
            retryDeadOfferers()
        }
        if (!stopped.get()) {
            throw RuntimeException("sesión XMPP murió; reconectando")
        }
    }

    // ---------------------------------------------------------------- señalización

    private fun handleSignaling(msg: String) {
        when {
            msg.startsWith("MPEER:") -> {
                val ev = JSONObject(msg.removePrefix("MPEER:"))
                val p = TodusAuth.normalizePhone(ev.optString("phone"))
                if (p.isNotEmpty() && p != phone) {
                    AppLog.i("[mesh] par nuevo en la sala: $p")
                    ensurePeer(p)
                }
            }
            msg.startsWith("MPEERGONE:") -> {
                val p = TodusAuth.normalizePhone(msg.removePrefix("MPEERGONE:"))
                AppLog.i("[mesh] par salió: $p")
                dropPeer(p)
            }
            msg.startsWith("MOFFER:") -> {
                // MOFFER:<room>:<src>:<sdp> — offer relayada de otro par.
                val parts = msg.removePrefix("MOFFER:").split(":", limit = 3)
                if (parts.size == 3) {
                    val src = TodusAuth.normalizePhone(parts[1])
                    if (src != phone) answerPeer(src, parts[2])
                }
            }
            msg.startsWith("MANSWER:") -> {
                // MANSWER:<room>:<src>:<sdp> — answer del central o de un par.
                val parts = msg.removePrefix("MANSWER:").split(":", limit = 3)
                if (parts.size == 3) {
                    val src = TodusAuth.normalizePhone(parts[1])
                    if (src == settings.central) applyTunnelAnswer(parts[2])
                    else applyPeerAnswer(src, parts[2])
                }
            }
            msg.startsWith("GWELCOME:") -> { /* ecos del latido: ya estamos dentro */ }
        }
    }

    // ---------------------------------------------------------------- WebRTC base

    private fun ensureFactory() {
        synchronized(WebRtcMesh::class.java) {
            if (factoryReady) return
            PeerConnectionFactory.initialize(
                PeerConnectionFactory.InitializationOptions.builder(context.applicationContext)
                    .setEnableInternalTracer(false)
                    .createInitializationOptions()
            )
            factory = PeerConnectionFactory.builder()
                .setVideoEncoderFactory(null)
                .setVideoDecoderFactory(null)
                .createPeerConnectionFactory()
            factoryReady = true
        }
    }

    private var factory: PeerConnectionFactory? = null

    /** SdpObserver síncrono que guarda la descripción creada. */
    private class CreateLatch : SdpObserver {
        val done = CountDownLatch(1)
        @Volatile var desc: SessionDescription? = null
        @Volatile var error: String? = null
        override fun onCreateSuccess(d: SessionDescription) { desc = d; done.countDown() }
        override fun onSetSuccess() { done.countDown() }
        override fun onCreateFailure(e: String?) { error = e; done.countDown() }
        override fun onSetFailure(e: String?) { error = e; done.countDown() }
    }

    /** SdpObserver simple de espera. */
    private class SetLatch : SdpObserver {
        val done = CountDownLatch(1)
        @Volatile var error: String? = null
        override fun onCreateSuccess(d: SessionDescription) {}
        override fun onSetSuccess() { done.countDown() }
        override fun onCreateFailure(e: String?) { error = e; done.countDown() }
        override fun onSetFailure(e: String?) { error = e; done.countDown() }
    }

    /** Observer de PC con marcador de ICE gathering completo + OnDataChannel. */
    private class PcObserver(
        private val onIceComplete: () -> Unit = {},
        private val onDataChannel: (DataChannel) -> Unit = {},
    ) : PeerConnection.Observer {
        override fun onIceCandidate(candidate: IceCandidate?) {}
        override fun onIceCandidatesRemoved(candidates: Array<out IceCandidate>?) {}
        override fun onIceConnectionChange(state: PeerConnection.IceConnectionState?) {
            if (state == PeerConnection.IceConnectionState.FAILED) onIceComplete()
        }
        override fun onIceConnectionReceivingChange(receiving: Boolean) {}
        override fun onIceGatheringChange(state: PeerConnection.IceGatheringState?) {
            if (state == PeerConnection.IceGatheringState.COMPLETE) onIceComplete()
        }
        override fun onAddStream(stream: MediaStream?) {}
        override fun onRemoveStream(stream: MediaStream?) {}
        override fun onDataChannel(dc: DataChannel) { onDataChannel(dc) }
        override fun onRenegotiationNeeded() {}
        override fun onSignalingChange(state: PeerConnection.SignalingState?) {}
        override fun onConnectionChange(newState: PeerConnection.PeerConnectionState?) {}
        override fun onTrack(transceiver: org.webrtc.RtpTransceiver?) {}
    }

    /** PC con TURN FORZADO (iceTransportsType = RELAY): solo saliente. */
    private fun newRelayPc(observer: PeerConnection.Observer): PeerConnection {
        val t = turn ?: throw RuntimeException("sin TURN creds")
        val iceServers = ArrayList<PeerConnection.IceServer>()
        for (u in t.uris) {
            iceServers.add(
                PeerConnection.IceServer.builder(u)
                    .setUsername(t.username)
                    .setPassword(t.password)
                    .createIceServer()
            )
        }
        val config = PeerConnection.RTCConfiguration(iceServers)
        config.iceTransportsType = PeerConnection.IceTransportsType.RELAY // TURN only
        config.sdpSemantics = PeerConnection.SdpSemantics.UNIFIED_PLAN
        return factory?.createPeerConnection(config, observer)
            ?: throw RuntimeException("createPeerConnection falló")
    }

    /**
     * Crea offer/answer con ICE vanilla: create → setLocalDescription →
     * espera el gathering completo (≤10 s) → SDP con candidatos.
     */
    private fun createSdp(pc: PeerConnection, offer: Boolean): String {
        val cl = CreateLatch()
        if (offer) pc.createOffer(cl, MediaConstraints()) else pc.createAnswer(cl, MediaConstraints())
        if (!cl.done.await(10, TimeUnit.SECONDS) || cl.desc == null) {
            throw RuntimeException("create${if (offer) "Offer" else "Answer"} falló: ${cl.error}")
        }
        val sl = SetLatch()
        pc.setLocalDescription(sl, cl.desc!!)
        if (!sl.done.await(10, TimeUnit.SECONDS) || sl.error != null) {
            throw RuntimeException("setLocalDescription falló: ${sl.error}")
        }
        val deadline = System.currentTimeMillis() + 10000
        while (System.currentTimeMillis() < deadline && !iceGathered(pc)) Thread.sleep(100)
        val local = pc.localDescription ?: throw RuntimeException("sin descripción local")
        if (!local.description.contains("a=candidate")) {
            AppLog.w("[webrtc] SDP sin candidatos ICE; la conexión puede fallar")
        }
        return local.description
    }

    private fun iceGathered(pc: PeerConnection): Boolean {
        val sdp = pc.localDescription?.description ?: return false
        // libwebrtc rellena todos los candidatos ANTES de llamar
        // onIceGatheringChange(COMPLETE); comprobación práctica:
        return pc.iceGatheringState() == PeerConnection.IceGatheringState.COMPLETE
    }

    // ---------------------------------------------------------------- túnel al central

    /** La APK SIEMPRE ofrece la PC del túnel contra el central (exit node). */
    private fun offerTunnel() {
        closeTunnel()
        var gatherDone = false
        val pc = newRelayPc(PcObserver(onIceComplete = { gatherDone = true }))
        val dc = pc.createDataChannel("vpn", DataChannel.Init())
        dc.registerObserver(tunnelDcObserver(dc))

        tunnelPc = pc
        tunnelDc = dc

        val cl = CreateLatch()
        pc.createOffer(cl, MediaConstraints())
        if (!cl.done.await(10, TimeUnit.SECONDS) || cl.desc == null) {
            throw RuntimeException("createOffer del túnel falló: ${cl.error}")
        }
        val sl = SetLatch()
        pc.setLocalDescription(sl, cl.desc!!)
        if (!sl.done.await(10, TimeUnit.SECONDS)) throw RuntimeException("SLD túnel falló")
        val deadline = System.currentTimeMillis() + 10000
        while (System.currentTimeMillis() < deadline && !gatherDone) Thread.sleep(100)
        val local = pc.localDescription ?: throw RuntimeException("sin descripción local del túnel")

        xmpp?.sendMessage(TodusAuth.buildJid(settings.central),
            "MOFFER:$room:$phone:${settings.central}:${local.description}")
        AppLog.i("[mesh] MOFFER del túnel enviada al central (${local.description.length} B)")
        stats.tunnelOffers.incrementAndGet()
    }

    private fun applyTunnelAnswer(sdp: String) {
        val pc = tunnelPc ?: return
        val sl = SetLatch()
        pc.setRemoteDescription(sl, SessionDescription(SessionDescription.Type.ANSWER, sdp))
        if (!sl.done.await(10, TimeUnit.SECONDS)) {
            AppLog.w("[mesh] setRemoteDescription del túnel falló: ${sl.error}")
            return
        }
        AppLog.i("[mesh] MANSWER del central aplicada (${sdp.length} B)")
    }

    private fun tunnelDcObserver(dc: DataChannel): DataChannel.Observer =
        object : DataChannel.Observer {
            override fun onBufferedAmountChange(l: Long) {}
            override fun onStateChange() {
                when (dc.state()) {
                    DataChannel.State.OPEN -> {
                        tunnelOpen = true
                        state = STATE_ACTIVE
                        AppLog.i("[mesh] túnel ABIERTO contra el central (exit node)")
                        stats.tunnelOpenAt = System.currentTimeMillis()
                        onTunnelOpened?.invoke()
                    }
                    DataChannel.State.CLOSED, DataChannel.State.CLOSING -> onTunnelDied()
                    else -> {}
                }
            }
            override fun onMessage(buffer: DataChannel.Buffer?) {
                buffer ?: return
                val data = ByteArray(buffer.data.remaining())
                buffer.data.get(data)
                var off = 0
                while (off < data.size) {
                    val f = TunnelProto.decode(data, off) ?: break
                    off += f.consumed
                    when (f.type) {
                        TunnelProto.FRAME_PONG -> { tunnelPongs++; stats.pongsRx.incrementAndGet() }
                        else -> {
                            stats.bytesTunnelRx.addAndGet(f.payload.size.toLong())
                            onTunnelFrame?.invoke(f)
                        }
                    }
                }
            }
        }

    private fun onTunnelDied() {
        if (!tunnelOpen) return
        tunnelOpen = false
        AppLog.w("[mesh] túnel cerrado; re-negociando en 3 s")
        onTunnelClosed?.invoke()
        if (!stopped.get()) {
            thread(name = "tunnel-retry", isDaemon = true) {
                Thread.sleep(3000)
                if (!stopped.get() && !tunnelOpen) {
                    try { offerTunnel() } catch (e: Exception) {
                        AppLog.w("[mesh] re-oferta del túnel falló: ${e.message}")
                    }
                }
            }
        }
    }

    private fun closeTunnel() {
        tunnelOpen = false
        try { tunnelDc?.close() } catch (e: Exception) {}
        try { tunnelPc?.dispose() } catch (e: Exception) {}
        tunnelDc = null
        tunnelPc = null
    }

    /** Envía un frame binario por el DataChannel del túnel. */
    fun sendToTunnel(frame: ByteArray): Boolean {
        val dc = tunnelDc ?: return false
        if (dc.state() != DataChannel.State.OPEN) return false
        synchronized(sendLock) {
            return try {
                dc.send(DataChannel.Buffer(ByteBuffer.wrap(frame), false))
                stats.bytesTunnelTx.addAndGet(frame.size.toLong())
                true
            } catch (e: Exception) {
                AppLog.w("[mesh] envío por túnel: ${e.message}")
                false
            }
        }
    }

    // ---------------------------------------------------------------- malla APK↔APK

    private fun ensurePeer(peerPhone: String) {
        if (peerPhone.isEmpty() || peerPhone == phone || peerPhone == settings.central) return
        synchronized(dcLock) {
            if (peers.containsKey(peerPhone)) return
            val info = PeerInfo(peerPhone, iAmOfferer = phone < peerPhone)
            peers[peerPhone] = info
            if (info.iAmOfferer) {
                offerPeer(peerPhone, 1)
            } else {
                AppLog.i("[mesh] par registrado (él ofrecerá): $peerPhone")
            }
        }
        onPeersChanged?.invoke()
    }

    private fun offerPeer(peerPhone: String, attempt: Int) {
        val info = synchronized(dcLock) { peers[peerPhone] } ?: return
        info.iAmOfferer = true
        thread(name = "mesh-offer-$peerPhone", isDaemon = true) {
            try {
                var gatherDone = false
                val pc = newRelayPc(PcObserver(onIceComplete = { gatherDone = true }))
                val dc = pc.createDataChannel("mesh", DataChannel.Init())
                dc.registerObserver(peerDcObserver(dc, info))
                synchronized(dcLock) {
                    peerConns.remove(peerPhone)?.dispose()
                    peerConns[peerPhone] = pc
                    peerDcs[peerPhone] = dc
                }

                val cl = CreateLatch()
                pc.createOffer(cl, MediaConstraints())
                if (!cl.done.await(10, TimeUnit.SECONDS) || cl.desc == null) {
                    throw RuntimeException("createOffer peer falló: ${cl.error}")
                }
                val sl = SetLatch()
                pc.setLocalDescription(sl, cl.desc!!)
                if (!sl.done.await(10, TimeUnit.SECONDS)) throw RuntimeException("SLD peer falló")
                val deadline = System.currentTimeMillis() + 10000
                while (System.currentTimeMillis() < deadline && !gatherDone) Thread.sleep(100)
                val local = pc.localDescription ?: throw RuntimeException("sin SDP local")

                xmpp?.sendMessage(TodusAuth.buildJid(settings.central),
                    "MOFFER:$room:$phone:$peerPhone:${local.description}")
                AppLog.i("[mesh] MOFFER mesh → $peerPhone (${local.description.length} B, intento $attempt)")
                stats.peerOffers.incrementAndGet()

                // Guarda de vida: reintento si el DC no abre en 35 s.
                Thread.sleep(35000)
                if (!stopped.get() && !info.dcOpen && attempt < 3) {
                    AppLog.w("[mesh] par sin DC en 35 s; reintentando: $peerPhone")
                    offerPeer(peerPhone, attempt + 1)
                }
            } catch (e: Exception) {
                AppLog.w("[mesh] offer a $peerPhone falló: ${e.message}")
                if (attempt < 3 && !stopped.get()) {
                    Thread.sleep(3000)
                    offerPeer(peerPhone, attempt + 1)
                }
            }
        }
    }

    private fun answerPeer(src: String, sdp: String) {
        val exists = synchronized(dcLock) { peers.containsKey(src) }
        val info = if (exists) synchronized(dcLock) { peers[src]!! }
        else {
            val ni = PeerInfo(src, iAmOfferer = false)
            synchronized(dcLock) { peers[src] = ni; ni }
        }
        // PC viva del answerer: ignorar MOFFER duplicado.
        val oldPc = synchronized(dcLock) { peerConns[src] }
        if (oldPc != null && oldPc.iceConnectionState() != PeerConnection.IceConnectionState.FAILED &&
            oldPc.iceConnectionState() != PeerConnection.IceConnectionState.CLOSED
        ) {
            return
        }
        synchronized(dcLock) {
            oldPc?.dispose()
            peerConns.remove(src)
            peerDcs.remove(src)
        }

        thread(name = "mesh-answer-$src", isDaemon = true) {
            try {
                var incoming: DataChannel? = null
                val pc = newRelayPc(PcObserver(
                    onDataChannel = { dc ->
                        dc.registerObserver(peerDcObserver(dc, info))
                        synchronized(dcLock) { peerDcs[src] = dc }
                        incoming = dc
                    },
                ))
                synchronized(dcLock) { peerConns[src] = pc }

                val sl = SetLatch()
                pc.setRemoteDescription(sl, SessionDescription(SessionDescription.Type.OFFER, sdp))
                if (!sl.done.await(10, TimeUnit.SECONDS) || sl.error != null) {
                    throw RuntimeException("SRD: ${sl.error}")
                }
                val answerSdp = createSdp(pc, offer = false)
                xmpp?.sendMessage(TodusAuth.buildJid(settings.central),
                    "MANSWER:$room:$phone:$src:$answerSdp")
                AppLog.i("[mesh] MANSWER mesh → $src (${answerSdp.length} B)")
                stats.peerAnswers.incrementAndGet()
            } catch (e: Exception) {
                AppLog.w("[mesh] answer a $src falló: ${e.message}")
                synchronized(dcLock) {
                    peerConns.remove(src)?.dispose()
                    peerDcs.remove(src)
                }
            }
        }
        onPeersChanged?.invoke()
    }

    private fun peerDcObserver(dc: DataChannel, info: PeerInfo): DataChannel.Observer =
        object : DataChannel.Observer {
            override fun onBufferedAmountChange(l: Long) {}
            override fun onStateChange() {
                when (dc.state()) {
                    DataChannel.State.OPEN -> {
                        info.dcOpen = true
                        AppLog.i("[mesh] DC mesh ABIERTO con ${info.phone}")
                        onPeersChanged?.invoke()
                    }
                    DataChannel.State.CLOSED, DataChannel.State.CLOSING -> {
                        info.dcOpen = false
                        onPeersChanged?.invoke()
                    }
                    else -> {}
                }
            }
            override fun onMessage(buffer: DataChannel.Buffer?) {
                buffer ?: return
                val data = ByteArray(buffer.data.remaining())
                buffer.data.get(data)
                var off = 0
                while (off < data.size) {
                    val f = TunnelProto.decode(data, off) ?: break
                    off += f.consumed
                    info.bytesRx += f.payload.size
                    when (f.type) {
                        TunnelProto.FRAME_PING -> sendToPeer(info.phone, TunnelProto.encodePong())
                        TunnelProto.FRAME_DATA -> {
                            val text = String(f.payload, Charsets.UTF_8)
                            if (text.startsWith("mesh-hola-")) stats.peerChats.incrementAndGet()
                        }
                        else -> {}
                    }
                }
            }
        }

    private fun applyPeerAnswer(src: String, sdp: String) {
        val pc = synchronized(dcLock) { peerConns[src] } ?: return
        val sl = SetLatch()
        pc.setRemoteDescription(sl, SessionDescription(SessionDescription.Type.ANSWER, sdp))
        if (!sl.done.await(10, TimeUnit.SECONDS)) {
            AppLog.w("[mesh] SRD peer $src falló: ${sl.error}")
            return
        }
        AppLog.i("[mesh] MANSWER de $src aplicada")
    }

    private fun dropPeer(peerPhone: String) {
        synchronized(dcLock) {
            peerConns.remove(peerPhone)?.dispose()
            peerDcs.remove(peerPhone)
            peers.remove(peerPhone)
        }
        onPeersChanged?.invoke()
    }

    private fun retryDeadOfferers() {
        val now = System.currentTimeMillis()
        for ((p, info) in peers.toList()) {
            if (info.iAmOfferer && !info.dcOpen) {
                synchronized(dcLock) {
                    if (peerConns[p] == null && now - (lastRetry[p] ?: 0) > 30000) {
                        lastRetry[p] = now
                        offerPeer(p, 1)
                    }
                }
            }
        }
    }

    // ---------------------------------------------------------------- API pública (UI + SOCKS)

    private val sidCounter = java.util.concurrent.atomic.AtomicLong(100)

    fun nextSid(): Long = sidCounter.incrementAndGet()

    fun openStream(sid: Long, target: String) = sendToTunnel(TunnelProto.encodeOpen(sid, target))
    fun streamData(sid: Long, data: ByteArray): Boolean {
        for (f in TunnelProto.chunked(sid, data)) {
            if (!sendToTunnel(f)) return false
        }
        return true
    }
    fun closeStream(sid: Long) = sendToTunnel(TunnelProto.encodeClose(sid))

    /** Snapshot de pares para la UI. */
    fun peersSnapshot(): List<PeerInfo> = synchronized(dcLock) { peers.values.toList() }

    /** Chat mesh: saludo P2P por cada DC abierto (mantiene la malla viva). */
    fun sendMeshChat() {
        synchronized(dcLock) {
            for ((p, info) in peers) {
                if (info.dcOpen) {
                    sendToPeer(p, TunnelProto.encodeData(1, "mesh-hola-$phone".toByteArray(Charsets.UTF_8)))
                    sendToPeer(p, TunnelProto.encodePing())
                }
            }
        }
    }

    /** Envía un frame binario al DataChannel de un par de la malla. */
    private fun sendToPeer(peerPhone: String, frame: ByteArray): Boolean {
        val info = peers[peerPhone] ?: return false
        val dc = synchronized(dcLock) { peerDcs[peerPhone] } ?: return false
        return try {
            if (dc.state() == DataChannel.State.OPEN) {
                dc.send(org.webrtc.DataChannel.Buffer(java.nio.ByteBuffer.wrap(frame), false))
                info.bytesTx += frame.size
                true
            } else {
                false
            }
        } catch (e: Exception) {
            false
        }
    }
}
