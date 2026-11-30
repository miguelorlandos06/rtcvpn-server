package cu.todus.relayvpn.mesh

import cu.todus.relayvpn.AppLog
import org.json.JSONObject
import java.io.BufferedReader
import java.io.InputStreamReader
import java.net.InetSocketAddress
import java.net.Socket
import java.util.Base64
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import javax.net.ssl.SSLContext
import javax.net.ssl.SSLSocket
import javax.net.ssl.TrustManager
import javax.net.ssl.X509TrustManager
import kotlin.concurrent.thread

/**
 * TodusXmpp — cliente XMPP de toDus sobre TLS (im.todus.cu:1756).
 * Puerto fiel del cliente Go (internal/todus/todus.go), con los espacios
 * de nombres ofuscados del protocolo:
 *
 *   stream  xmlns='jc'  (xmlns:stream='x1')
 *   SASL    <ah xmlns='ah:ns' e='PLAIN'>base64</ah>
 *   bind    <iq><b1 xmlns='x4'><re>resource</re></b1></iq>
 *   mensaje <m o='jid' t='c'><k xmlns='x8'/><b>cuerpo</b></m>
 *
 * El cuerpo DEBE ir dentro de <b> precedido de <k xmlns='x8'/>: el texto
 * plano como hijo directo de <m> es descartado por el servidor toDus.
 *
 * El resource usa el md5 del teléfono + sufijo propio para no chocar con
 * la app oficial (md5(phone)_Android) cuando ambas conviven en toDus.
 */
class TodusXmpp private constructor(
    val phone: String,
    val jid: String,
    private val token: String,
    private val socket: SSLSocket,
    private val protect: ((Socket) -> Boolean)?,
) {
    companion object {
        private const val XMPP_HOST = "im.todus.cu"
        private const val XMPP_PORT = 1756
        private const val TURN_JID = "tturn@im.todus.cu"

        /** Conecta + handshake + reader. Lanza si algo falla. */
        fun connect(phone: String, token: String, protect: ((Socket) -> Boolean)? = null): TodusXmpp {
            val p = TodusAuth.normalizePhone(phone)
            val jid = TodusAuth.buildJid(p)
            val raw = Socket()
            protect?.invoke(raw)
            raw.connect(InetSocketAddress(XMPP_HOST, XMPP_PORT), 15000)
            raw.tcpNoDelay = true

            val sc = SSLContext.getInstance("TLS")
            sc.init(null, arrayOf<TrustManager>(object : X509TrustManager {
                override fun checkClientTrusted(chain: Array<java.security.cert.X509Certificate>, authType: String) {}
                override fun checkServerTrusted(chain: Array<java.security.cert.X509Certificate>, authType: String) {}
                override fun getAcceptedIssuers(): Array<java.security.cert.X509Certificate> = arrayOf()
            }), java.security.SecureRandom())
            val socket = raw.startTls(sc) ?: throw RuntimeException("TLS contra $XMPP_HOST falló")

            val x = TodusXmpp(p, jid, token, socket, protect)
            x.handshake()
            x.readerThread = thread(name = "xmpp-reader", isDaemon = true) { x.readLoop() }
            x.heartbeatThread = thread(name = "xmpp-heartbeat", isDaemon = true) { x.heartbeatLoop() }
            AppLog.i("[xmpp] conectado y listo ($jid)")
            return x
        }

        private fun Socket.startTls(sc: SSLContext): SSLSocket? {
            val factory = sc.socketFactory
            val ssl = factory.createSocket(this, this.inetAddress.hostName, this.port, true) as SSLSocket
            ssl.startHandshake()
            return ssl
        }

        private fun randomId(n: Int): String {
            val chars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
            val r = java.security.SecureRandom()
            return (1..n).map { chars[r.nextInt(chars.length)] }.joinToString("")
        }
    }

    private val writeLock = Any()
    val msgQueue = LinkedBlockingQueue<String>(256)
    private val iqQueue = LinkedBlockingQueue<String>(64)
    @Volatile private var readerThread: Thread? = null
    @Volatile private var heartbeatThread: Thread? = null
    private val closed = AtomicBoolean(false)

    // ---------------------------------------------------------------- handshake

    private fun handshake() {
        writeRaw("<stream:stream xmlns='jc' o='im.todus.cu' xmlns:stream='x1' v='1.0'>")
        readUntil("<stream:features>")

        val auth = ByteArray(1 + phone.length + 1 + token.length)
        auth[0] = 0
        System.arraycopy(phone.toByteArray(), 0, auth, 1, phone.length)
        auth[1 + phone.length] = 0
        System.arraycopy(token.toByteArray(), 0, auth, 2 + phone.length, token.length)
        val b64 = Base64.getEncoder().encodeToString(auth)
        writeRaw("<ah xmlns='ah:ns' e='PLAIN'>$b64</ah>")
        val resp = readUntilAny("<ok", "<not-authorized", "<failure")
        if (resp.contains("<not-authorized") || resp.contains("<failure")) {
            throw RuntimeException("XMPP auth rechazada (token inválido/expirado)")
        }

        writeRaw("<stream:stream xmlns='jc' o='im.todus.cu' xmlns:stream='x1' v='1.0'>")
        readUntil("<stream:features>")

        // Resource: md5(phone)_TodusVPN (distinto del _Android oficial para
        // coexistir con la app oficial del mismo número).
        val resource = TodusAuth.md5Hex(phone) + "_TodusVPN"
        writeRaw("<iq i='${randomId(12)}' t='set'><b1 xmlns='x4'><re>$resource</re></b1></iq>")
        readUntil("</iq>")

        writeRaw("<p/>")
    }

    private fun writeRaw(s: String) {
        synchronized(writeLock) {
            socket.soTimeout = 10000 // solo para el write no aplica, pero mantiene el socket vivo
            socket.outputStream.write(s.toByteArray(Charsets.UTF_8))
            socket.outputStream.flush()
        }
    }

    private fun readUntil(terminator: String, timeoutMs: Long = 15000): String {
        val br = BufferedReader(InputStreamReader(socket.inputStream, Charsets.UTF_8))
        val sb = StringBuilder()
        val deadline = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < deadline) {
            if (br.ready()) {
                val c = br.read()
                if (c < 0) throw RuntimeException("XMPP stream cerrado")
                sb.append(c.toChar())
                if (sb.toString().contains(terminator)) return sb.toString()
            } else {
                Thread.sleep(25)
            }
        }
        throw RuntimeException("timeout esperando $terminator")
    }

    private fun readUntilAny(vararg terminators: String, timeoutMs: Long = 15000): String {
        val br = BufferedReader(InputStreamReader(socket.inputStream, Charsets.UTF_8))
        val sb = StringBuilder()
        val deadline = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < deadline) {
            if (br.ready()) {
                val c = br.read()
                if (c < 0) throw RuntimeException("XMPP stream cerrado")
                sb.append(c.toChar())
                val s = sb.toString()
                for (t in terminators) if (s.contains(t)) return s
            } else {
                Thread.sleep(25)
            }
        }
        throw RuntimeException("timeout esperando ${terminators.joinToString()}")
    }

    // ---------------------------------------------------------------- reader

    private fun readLoop() {
        val buf = ByteArray(8192)
        val acc = StringBuilder()
        try {
            while (!closed.get()) {
                val n = socket.inputStream.read(buf)
                if (n < 0) break
                acc.append(String(buf, 0, n, Charsets.UTF_8))
                // Extraer stanzas completas.
                while (true) {
                    val (stanza, rest) = extractStanza(acc.toString()) ?: break
                    acc.setLength(0)
                    acc.append(rest)
                    dispatch(stanza)
                }
            }
        } catch (e: Exception) {
            if (!closed.get()) AppLog.w("[xmpp] reader fin: ${e.message}")
        }
        if (!closed.get()) {
            closed.set(true)
            msgQueue.clear()
        }
    }

    private fun dispatch(stanza: String) {
        if (stanza.startsWith("<m ") || stanza.startsWith("<m>")) {
            val body = extractMessageBody(stanza)
            if (body.isNotEmpty()) {
                if (!msgQueue.offer(body)) {
                    AppLog.w("[xmpp] msgQueue lleno, mensaje descartado")
                }
            }
        } else if (stanza.startsWith("<iq ") || stanza.startsWith("<iq>")) {
            if (!iqQueue.offer(stanza)) {
                AppLog.w("[xmpp] iqQueue lleno, IQ descartada")
            }
        }
    }

    /** Extrae la primera stanza XML completa de s; null si incompleta. */
    private fun extractStanza(s: String): Pair<String, String>? {
        val start = s.indexOf('<')
        if (start < 0) return null
        val after = s.substring(start)
        // Self-closing primero.
        val sc = after.indexOf("/>")
        val gt = after.indexOf('>')
        if (sc >= 0 && (gt < 0 || sc < gt)) {
            return Pair(after.substring(0, sc + 2), s.substring(0, start) + after.substring(sc + 2))
        }
        if (gt < 0) return null
        var tagName = after.substring(1, gt)
        val sp = tagName.indexOfFirst { it == ' ' || it == '\t' }
        if (sp >= 0) tagName = tagName.substring(0, sp)
        tagName = tagName.trimEnd('/')
        val closeTag = "</$tagName>"
        val end = after.indexOf(closeTag)
        if (end < 0) return null
        val total = end + closeTag.length
        return Pair(after.substring(0, total), s.substring(0, start) + after.substring(total))
    }

    /** Cuerpo <b>...</b> de una stanza <m> (soporta <b> anidados). */
    private fun extractMessageBody(stanza: String): String {
        val start = stanza.indexOf("<b")
        if (start < 0) return ""
        val gt = stanza.indexOf('>', start)
        if (gt < 0) return ""
        if (stanza.substring(start, gt + 1).endsWith("/>")) return ""
        val content = stanza.substring(gt + 1)
        var depth = 1
        var idx = 0
        while (idx < content.length) {
            val nextOpen = content.indexOf("<b", idx)
            val nextClose = content.indexOf("</b>", idx)
            if (nextClose < 0) break
            if (nextOpen >= 0 && nextOpen < nextClose) {
                depth++
                idx = nextOpen + 2
                continue
            }
            depth--
            if (depth == 0) {
                return unescapeXml(content.substring(0, idx + nextClose))
            }
            idx = nextClose + 4
        }
        return unescapeXml(content)
    }

    private fun escapeXml(s: String) = s
        .replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
        .replace("'", "&apos;").replace("\"", "&quot;")

    private fun unescapeXml(s: String) = s
        .replace("&lt;", "<").replace("&gt;", ">").replace("&quot;", "\"")
        .replace("&apos;", "'").replace("&amp;", "&")

    // ---------------------------------------------------------------- heartbeat

    private fun heartbeatLoop() {
        // 25 s: el cliente oficial late cada 30 s; con más silencio toDus corta.
        while (!closed.get()) {
            Thread.sleep(25000)
            if (closed.get()) return
            try {
                writeRaw(" ")
            } catch (e: Exception) {
                closed.set(true)
                return
            }
        }
    }

    // ---------------------------------------------------------------- API

    fun sendMessage(toJid: String, body: String) {
        val stanza = "<m o='$toJid' t='c' i='${randomId(16)}' xmlns='jc'>" +
                "<k xmlns='x8'/>" +
                "<b>${escapeXml(body)}</b>" +
                "</m>"
        writeRaw(stanza)
    }

    /** IQ get/set con espera de respuesta (match por id). */
    fun sendIQ(to: String, payload: String, timeoutMs: Long = 15000): String {
        val id = randomId(12)
        writeRaw("<iq i='$id' t='get' o='$to'>$payload</iq>")
        val deadline = System.currentTimeMillis() + timeoutMs
        while (System.currentTimeMillis() < deadline) {
            val resp = iqQueue.poll(500, TimeUnit.MILLISECONDS) ?: continue
            if (resp.contains(id)) return resp
            // respuesta de otra IQ: re-encolar para no perderla
            iqQueue.offer(resp)
        }
        throw RuntimeException("IQ timeout")
    }

    /** Credenciales TURN (IQ a tturn@im.todus.cu, JSON en base64). */
    class TurnCreds(val uris: List<String>, val username: String, val password: String, val ttl: Long)

    fun fetchTurnCreds(): TurnCreds {
        val payload = "<query xmlns='todus:turn:cred' userId='$jid'/>"
        val resp = sendIQ(TURN_JID, payload)
        val m = Regex("(?s)<query[^>]*xmlns=['\"]todus:turn:cred['\"][^>]*>(.*?)</query>").find(resp)
            ?: throw RuntimeException("TURN IQ sin <query>: ${resp.take(200)}")
        val decoded = String(Base64.getDecoder().decode(m.groupValues[1].trim()), Charsets.UTF_8)
        val json = JSONObject(decoded)
        val uris = ArrayList<String>()
        val arr = json.getJSONArray("uris")
        for (i in 0 until arr.length()) {
            val o = arr.getJSONObject(i)
            var uri = o.getString("uri")
            if (o.optString("proto") == "tcp" && !uri.contains("transport=tcp")) uri += "?transport=tcp"
            uris.add(uri)
        }
        val creds = TurnCreds(uris, json.getString("username"), json.getString("password"), json.optLong("ttl", 0))
        AppLog.i("[xmpp] TURN creds OK (${uris.size} URIs, ttl=${creds.ttl}s)")
        return creds
    }

    /** Siguiente mensaje entrante (null en timeout; false si la sesión murió). */
    fun recvMessage(timeoutMs: Long): Pair<String?, Boolean> {
        if (closed.get()) return Pair(null, false)
        val msg = msgQueue.poll(timeoutMs, TimeUnit.MILLISECONDS) ?: return Pair(null, true)
        return Pair(msg, true)
    }

    fun isClosed() = closed.get()

    fun close() {
        if (closed.getAndSet(true)) return
        try {
            writeRaw("</stream:stream>")
        } catch (e: Exception) { /* ignorar */ }
        try {
            socket.close()
        } catch (e: Exception) { /* ignorar */ }
        msgQueue.clear()
    }
}
