package cu.todus.relayvpn.mesh

import android.util.Base64
import cu.todus.relayvpn.AppLog
import org.json.JSONObject
import java.io.ByteArrayOutputStream
import java.net.HttpURLConnection
import java.net.URL
import java.security.MessageDigest
import java.util.Random
import javax.net.ssl.HttpsURLConnection
import javax.net.ssl.SSLContext
import javax.net.ssl.TrustManager
import javax.net.ssl.X509TrustManager
import java.security.SecureRandom
import java.security.cert.X509Certificate

/**
 * TodusAuth — login de toDus: el token (JWT) se obtiene con el PHONE y el
 * PASSWORD, exactamente como ToDusAuthMixin.login() del SDK Python:
 *
 *   POST https://auth.todus.cu/v2/auth/token
 *   content-type: application/x-protobuf
 *   protobuf: sf(1, phone) + sf(2, password) + sf(3, nonce150) + sf(4, "30102")
 *
 * Si la cuenta no valida password, cae automáticamente al login de
 * solo-número (el endpoint acepta un UUID universal como secreto).
 */
object TodusAuth {

    private const val AUTH_URL = "https://auth.todus.cu/v2/auth/token"
    private const val PHONE_ONLY_SECRET = "fake1234567890abcdef12345678"
    private const val VERSION_NAME = "2.1.2"
    private const val VERSION_CODE = "30102"

    /** JWT + de dónde vino (para la UI y el log). */
    class Result(val jwt: String, val method: String)

    /** protobuf wire-type 2 (length-delimited). */
    private fun sf(fieldNumber: Int, value: ByteArray): ByteArray {
        val tag = ((fieldNumber shl 3) or 2).toByte()
        val len = varint(value.size.toLong())
        val out = ByteArrayOutputStream()
        out.write(byteArrayOf(tag))
        out.write(len)
        out.write(value)
        return out.toByteArray()
    }

    private fun varint(v: Long): ByteArray {
        var x = v
        val out = ArrayList<Byte>()
        while (x > 0x7f) {
            out.add(((x and 0x7f) or 0x80).toByte())
            x = x shr 7
        }
        out.add((x and 0x7f).toByte())
        return out.toByteArray()
    }

    /** Normaliza un teléfono cubano a 10 dígitos nacionales. */
    fun normalizePhone(phone: String): String {
        val cleaned = phone.filter { it in '0'..'9' }
        return when {
            cleaned.length == 10 && cleaned.startsWith("53") -> cleaned
            cleaned.length == 12 && cleaned.startsWith("53") -> cleaned.substring(2)
            else -> cleaned
        }
    }

    fun buildJid(phone: String): String = normalizePhone(phone) + "@im.todus.cu"

    /** md5 hex (lo usa el SDK para el resource XMPP). */
    fun md5Hex(s: String): String {
        val d = MessageDigest.getInstance("MD5").digest(s.toByteArray(Charsets.UTF_8))
        return d.joinToString("") { String.format("%02x", it) }
    }

    private fun trustAllCerts(): Array<TrustManager> = arrayOf(object : X509TrustManager {
        override fun checkClientTrusted(chain: Array<X509Certificate>, authType: String) {}
        override fun checkServerTrusted(chain: Array<X509Certificate>, authType: String) {}
        override fun getAcceptedIssuers(): Array<X509Certificate> = arrayOf()
    })

    /** POST protobuf; devuelve el body crudo. */
    private fun post(body: ByteArray, userAgent: String, contentType: String): ByteArray {
        val conn = URL(AUTH_URL).openConnection() as HttpsURLConnection
        try {
            val sc = SSLContext.getInstance("TLS")
            sc.init(null, trustAllCerts(), SecureRandom())
            conn.sslSocketFactory = sc.socketFactory
            conn.connectTimeout = 30000
            conn.readTimeout = 30000
            conn.requestMethod = "POST"
            conn.doOutput = true
            conn.setRequestProperty("Host", "auth.todus.cu")
            conn.setRequestProperty("User-Agent", userAgent)
            conn.setRequestProperty("Content-Type", contentType)
            conn.outputStream.use { it.write(body) }
            val code = conn.responseCode
            val raw = (if (code in 200..299) conn.inputStream else conn.errorStream)?.use { it.readBytes() }
                ?: ByteArray(0)
            if (code !in 200..299) {
                throw RuntimeException("login HTTP $code: ${String(raw).take(120)}")
            }
            return raw
        } finally {
            conn.disconnect()
        }
    }

    private fun extractJwt(raw: ByteArray): String {
        val text = String(raw, Charsets.ISO_8859_1)
        val m = Regex("eyJ[a-zA-Z0-9_-]+\\.[a-zA-Z0-9_-]+\\.[a-zA-Z0-9_-]+").find(text)
            ?: throw RuntimeException("JWT no encontrado en la respuesta: ${text.take(120)}")
        return m.value
    }

    /**
     * Login con phone+password (protobuf del SDK). Lanza si el servidor
     * rechaza las credenciales.
     */
    fun loginWithPassword(phone: String, password: String): String {
        val p = normalizePhone(phone)
        val pw = password.trim()
        if (pw.isEmpty()) return loginWithPhoneOnly(phone)
        val nonce = randomHex(75) // 150 caracteres
        val body = ByteArrayOutputStream()
        body.write(sf(1, p.toByteArray(Charsets.UTF_8)))
        body.write(sf(2, pw.toByteArray(Charsets.UTF_8)))
        body.write(sf(3, nonce.toByteArray(Charsets.UTF_8)))
        body.write(sf(4, VERSION_CODE.toByteArray(Charsets.UTF_8)))
        val raw = post(body.toByteArray(), "ToDus $VERSION_NAME Auth", "application/x-protobuf")
        val jwt = extractJwt(raw)
        AppLog.i("[auth] login phone+password OK (teléfono $p)")
        return jwt
    }

    /**
     * Login de solo-número: el endpoint acepta un UUID universal como
     * secreto (debilidad documentada del protocolo toDus).
     */
    fun loginWithPhoneOnly(phone: String): String {
        val p = normalizePhone(phone)
        val body = ByteArrayOutputStream()
        body.write(sf(1, p.toByteArray(Charsets.UTF_8)))
        body.write(sf(2, PHONE_ONLY_SECRET.toByteArray(Charsets.UTF_8)))
        val raw = post(body.toByteArray(), "ToDus 2.1.1", "application/octet-stream")
        val jwt = extractJwt(raw)
        AppLog.i("[auth] login solo-número OK (teléfono $p)")
        return jwt
    }

    /**
     * El flujo de la APK: token con phone+password; si la cuenta no valida
     * password (o no se puso), usa el secreto universal.
     */
    fun login(phone: String, password: String): Result {
        if (password.isNotBlank()) {
            try {
                return Result(loginWithPassword(phone, password), "phone+password")
            } catch (e: Exception) {
                AppLog.w("[auth] password rechazada (${e.message}); usando login de solo-número")
            }
        }
        return Result(loginWithPhoneOnly(phone), "solo-número")
    }

    /** exp del JWT (unix ts, sin verificar firma). 0 si no se puede. */
    fun jwtExp(token: String): Long {
        val parts = token.split(".")
        if (parts.size < 2) return 0
        return try {
            val payload = String(Base64.decode(parts[1], Base64.URL_SAFE or Base64.NO_PADDING or Base64.NO_WRAP), Charsets.UTF_8)
            JSONObject(payload).optLong("exp", 0L)
        } catch (e: Exception) {
            0L
        }
    }

    private fun randomHex(nBytes: Int): String {
        val b = ByteArray(nBytes)
        SecureRandom().nextBytes(b)
        return b.joinToString("") { String.format("%02x", it) }
    }
}
