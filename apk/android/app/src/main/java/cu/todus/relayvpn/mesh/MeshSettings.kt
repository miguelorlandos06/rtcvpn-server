package cu.todus.relayvpn.mesh

import android.content.Context
import android.content.SharedPreferences

/**
 * MeshSettings — configuración de la VPN mesh (persistida en
 * SharedPreferences; la editable desde la pantalla de Ajustes).
 *
 * El usuario pone su NÚMERO DE TELÉFONO y su CONTRASEÑA: el token se
 * obtiene con ambos (login protobuf v2 de toDus, con fallback automático
 * al secreto universal si la cuenta no valida password).
 */
data class MeshSettings(
    val phone: String,          // número del usuario (ej. 5xxxxxxx)
    val password: String,       // password de la cuenta toDus (opcional)
    val central: String,        // número central: la sala la crea el servidor
    val room: String,           // sala VPN (por defecto "vpn")
    val socksPort: Int,         // SOCKS5 local para la pila TUN
    val remoteDns: List<String>,// DNS remotas del TUN
    val ipv6Enabled: Boolean,   // capturar ::/0
    val allowedApps: List<String>, // lista blanca de apps (vacía = todo)
    val maxSessions: Int = 16,      // tope de sesiones TCP de la pila TUN
    val udpMaxPacketSize: Int = 65507, // tope de datagrama UDP
) {
    companion object {
        private const val PREFS = "mesh_settings"

        const val DEFAULT_CENTRAL = "5351430352"
        const val DEFAULT_ROOM = "vpn"
        const val DEFAULT_SOCKS_PORT = 1080
        const val DEFAULT_DNS = "8.8.8.8, 1.1.1.1"

        const val KEY_PHONE = "phone"
        const val KEY_PASSWORD = "password"
        const val KEY_CENTRAL = "central"
        const val KEY_ROOM = "room"
        const val KEY_SOCKS_PORT = "socks_port"
        const val KEY_DNS = "remote_dns"
        const val KEY_IPV6 = "ipv6_enabled"
        const val KEY_ALLOWED_APPS = "allowed_apps"

        fun prefs(context: Context): SharedPreferences =
            context.getSharedPreferences(PREFS, Context.MODE_PRIVATE)

        fun fromPrefs(context: Context): MeshSettings {
            val p = prefs(context)
            val dnsRaw = p.getString(KEY_DNS, DEFAULT_DNS) ?: DEFAULT_DNS
            val dns = dnsRaw.split(",").map { it.trim() }.filter { it.isNotEmpty() }
            val appsRaw = p.getString(KEY_ALLOWED_APPS, "") ?: ""
            return MeshSettings(
                phone = (p.getString(KEY_PHONE, "") ?: "").trim(),
                password = p.getString(KEY_PASSWORD, "") ?: "",
                central = (p.getString(KEY_CENTRAL, DEFAULT_CENTRAL) ?: DEFAULT_CENTRAL).trim(),
                room = (p.getString(KEY_ROOM, DEFAULT_ROOM) ?: DEFAULT_ROOM).trim().ifEmpty { DEFAULT_ROOM },
                socksPort = p.getInt(KEY_SOCKS_PORT, DEFAULT_SOCKS_PORT),
                remoteDns = if (dns.isEmpty()) listOf("8.8.8.8", "1.1.1.1") else dns,
                ipv6Enabled = p.getBoolean(KEY_IPV6, false),
                allowedApps = appsRaw.split("\n").map { it.trim() }.filter { it.isNotEmpty() },
            )
        }

        fun apply(context: Context, values: Map<String, Any>) {
            val p = prefs(context).edit()
            for ((k, v) in values) {
                when (v) {
                    is String -> p.putString(k, v)
                    is Boolean -> p.putBoolean(k, v)
                    is Int -> p.putInt(k, v)
                    is Long -> p.putLong(k, v)
                    is Float -> p.putFloat(k, v)
                }
            }
            p.apply()
        }

        /** Snapshot para la UI. */
        fun snapshot(context: Context): Map<String, Any> {
            val s = fromPrefs(context)
            return mapOf(
                KEY_PHONE to s.phone,
                KEY_PASSWORD to s.password,
                KEY_CENTRAL to s.central,
                KEY_ROOM to s.room,
                KEY_SOCKS_PORT to s.socksPort,
                KEY_DNS to s.remoteDns.joinToString(", "),
                KEY_IPV6 to s.ipv6Enabled,
                KEY_ALLOWED_APPS to s.allowedApps.joinToString("\n"),
            )
        }
    }

    /** ¿Configurado lo mínimo para arrancar? */
    fun isConfigured(): Boolean = phone.length >= 8
}
