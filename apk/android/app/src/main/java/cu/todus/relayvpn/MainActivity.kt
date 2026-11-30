package cu.todus.relayvpn

import android.content.Intent
import android.os.Bundle
import android.os.Handler
import android.os.Looper
import android.view.View
import android.widget.Button
import android.widget.LinearLayout
import android.widget.TextView
import androidx.appcompat.app.AppCompatActivity
import androidx.cardview.widget.CardView
import cu.todus.relayvpn.mesh.MeshSettings
import cu.todus.relayvpn.vpn.TodusVpnService
import java.util.Locale

/**
 * Pantalla principal de la VPN de malla: estado del túnel, control de
 * conexión, estadísticas en vivo y lista de pares de la sala.
 *
 *   ┌───────────────────────────────┐
 *   │  ToDus VPN · Malla            │
 *   │  ┌─────────────────────────┐  │
 *   │  │      ● ACTIVA           │  │
 *   │  │  túnel + N pares        │  │
 *   │  └─────────────────────────┘  │
 *   │  [ CONECTAR / DESCONECTAR ]   │
 *   │  ↓ bajada   ↑ subida   ⏱ time │
 *   │  ── Pares de la sala ──       │
 *   │  · 53xxxxxxx  ● conectado     │
 *   └───────────────────────────────┘
 */
class MainActivity : AppCompatActivity() {

    private val handler = Handler(Looper.getMainLooper())
    private lateinit var statusDot: View
    private lateinit var statusTitle: TextView
    private lateinit var statusSub: TextView
    private lateinit var statusDetail: TextView
    private lateinit var btnToggle: Button
    private lateinit var btnSettings: Button
    private lateinit var btnLog: Button
    private lateinit var statDown: TextView
    private lateinit var statUp: TextView
    private lateinit var statPeers: TextView
    private lateinit var statUptime: TextView
    private lateinit var peersCard: CardView
    private lateinit var peersList: LinearLayout
    private lateinit var notConfigured: TextView

    private val refresh = object : Runnable {
        override fun run() {
            refreshUi()
            handler.postDelayed(this, 1000)
        }
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContentView(R.layout.activity_main)

        statusDot = findViewById(R.id.statusDot)
        statusTitle = findViewById(R.id.statusTitle)
        statusSub = findViewById(R.id.statusSub)
        statusDetail = findViewById(R.id.statusDetail)
        btnToggle = findViewById(R.id.btnToggle)
        btnSettings = findViewById(R.id.btnSettings)
        btnLog = findViewById(R.id.btnLog)
        statDown = findViewById(R.id.statDown)
        statUp = findViewById(R.id.statUp)
        statPeers = findViewById(R.id.statPeers)
        statUptime = findViewById(R.id.statUptime)
        peersCard = findViewById(R.id.peersCard)
        peersList = findViewById(R.id.peersList)
        notConfigured = findViewById(R.id.notConfigured)

        btnToggle.setOnClickListener { toggleVpn() }
        btnSettings.setOnClickListener {
            startActivity(Intent(this, SettingsActivity::class.java))
        }
        btnLog.setOnClickListener {
            startActivity(Intent(this, LogActivity::class.java))
        }
    }

    override fun onResume() {
        super.onResume()
        refreshUi()
        handler.postDelayed(refresh, 1000)
    }

    override fun onPause() {
        super.onPause()
        handler.removeCallbacks(refresh)
    }

    private fun toggleVpn() {
        val service = TodusVpnService.instance
        if (service != null && TodusVpnService.state != TodusVpnService.STATE_STOPPED) {
            service.stopVpn()
        } else {
            val settings = MeshSettings.fromPrefs(this)
            if (!settings.isConfigured()) {
                startActivity(Intent(this, SettingsActivity::class.java))
                return
            }
            val intent = Intent(this, TodusVpnService::class.java)
            intent.action = TodusVpnService.ACTION_START
            startService(intent)
        }
    }

    private fun refreshUi() {
        val state = TodusVpnService.state
        val service = TodusVpnService.instance
        val settings = MeshSettings.fromPrefs(this)

        val configured = settings.isConfigured()
        notConfigured.visibility = if (configured) View.GONE else View.VISIBLE
        notConfigured.text = getString(R.string.not_configured)

        // Estado central.
        val (colorRes, title) = when (state) {
            TodusVpnService.STATE_ACTIVE -> Pair(R.color.statusActive, getString(R.string.state_active))
            TodusVpnService.STATE_CONNECTING -> Pair(R.color.statusConnecting, getString(R.string.state_connecting))
            TodusVpnService.STATE_ERROR -> Pair(R.color.statusError, getString(R.string.state_error))
            else -> Pair(R.color.statusStopped, getString(R.string.state_stopped))
        }
        statusDot.background?.setTint(getColor(colorRes))
        statusTitle.text = title

        val engine = service?.engine
        if (engine != null) {
            val mesh = engine.mesh
            statusSub.text = getString(
                R.string.status_sub,
                settings.central, settings.room,
                if (mesh.tunnelOpen) getString(R.string.tunnel_open) else getString(R.string.tunnel_closed)
            )
            // Detalle del estado fino del mesh (conectando a toDus, sala, etc.).
            statusDetail.text = when (mesh.state) {
                WebRtcMesh_STATE_ERROR -> getString(R.string.mesh_error, mesh.lastError ?: "")
                else -> mesh.state
            }

            // Estadísticas.
            val stats = service.stats
            statDown.text = formatBytes(stats.bytesDown.get())
            statUp.text = formatBytes(stats.bytesUp.get())
            statPeers.text = mesh.peersSnapshot().count { it.dcOpen }.toString()
            statUptime.text = formatDuration(stats.uptimeMillis())

            // Pares de la malla.
            val peers = mesh.peersSnapshot()
            peersCard.visibility = if (peers.isEmpty()) View.GONE else View.VISIBLE
            peersList.removeAllViews()
            for (p in peers) {
                val row = layoutInflater.inflate(R.layout.item_peer, peersList, false)
                row.findViewById<TextView>(R.id.peerPhone).text = p.phone
                row.findViewById<TextView>(R.id.peerStatus).text =
                    if (p.dcOpen) getString(R.string.peer_connected) else getString(R.string.peer_connecting)
                row.findViewById<View>(R.id.peerDot).background?.setTint(
                    getColor(if (p.dcOpen) R.color.statusActive else R.color.statusConnecting)
                )
                row.findViewById<TextView>(R.id.peerBytes).text =
                    "↓${formatBytes(p.bytesRx)} ↑${formatBytes(p.bytesTx)}"
                peersList.addView(row)
            }
        } else {
            statusSub.text = getString(R.string.status_sub_idle, settings.central, settings.room)
            statusDetail.text = ""
            statDown.text = "—"
            statUp.text = "—"
            statPeers.text = "—"
            statUptime.text = "—"
            peersCard.visibility = View.GONE
        }

        // Botón principal.
        val running = state != TodusVpnService.STATE_STOPPED && state != TodusVpnService.STATE_ERROR
        btnToggle.text = if (running) getString(R.string.btn_disconnect) else getString(R.string.btn_connect)
        btnToggle.setBackgroundColor(
            getColor(if (running) R.color.btnDanger else if (configured) R.color.accent else R.color.btnMuted)
        )
    }

    // Alias para legibilidad del when.
    private val WebRtcMesh_STATE_ERROR = cu.todus.relayvpn.mesh.WebRtcMesh.STATE_ERROR

    private fun formatBytes(v: Long): String = when {
        v < 1024 -> "$v B"
        v < 1024 * 1024 -> String.format(Locale.US, "%.1f KB", v / 1024.0)
        v < 1024L * 1024 * 1024 -> String.format(Locale.US, "%.2f MB", v / 1048576.0)
        else -> String.format(Locale.US, "%.2f GB", v / 1073741824.0)
    }

    private fun formatDuration(ms: Long): String {
        val s = ms / 1000
        val h = s / 3600
        val m = (s % 3600) / 60
        val sec = s % 60
        return if (h > 0) String.format(Locale.US, "%dh %02dm", h, m)
        else String.format(Locale.US, "%02d:%02d", m, sec)
    }
}
