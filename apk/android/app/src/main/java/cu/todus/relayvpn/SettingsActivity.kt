package cu.todus.relayvpn

import android.content.Intent
import android.os.Bundle
import android.text.InputType
import android.widget.Button
import android.widget.EditText
import android.widget.Switch
import android.widget.TextView
import android.widget.Toast
import androidx.appcompat.app.AppCompatActivity
import cu.todus.relayvpn.mesh.MeshSettings
import cu.todus.relayvpn.vpn.TodusVpnService

/**
 * Ajustes de la VPN de malla. Lo esencial arriba:
 *
 *   1. TU NÚMERO — el teléfono toDus desde el que te unes a la sala.
 *   2. CONTRASEÑA — el token se obtiene con teléfono+contraseña (si la
 *      cuenta no valida password, la app cae automáticamente al login de
 *      solo-número).
 *   3. NÚMERO CENTRAL — el servidor que creó la sala (5351430352).
 *
 * Debajo: sala, SOCKS, DNS, IPv6 y lista blanca de apps.
 */
class SettingsActivity : AppCompatActivity() {

    private lateinit var editPhone: EditText
    private lateinit var editPassword: EditText
    private lateinit var editCentral: EditText
    private lateinit var editRoom: EditText
    private lateinit var editSocksPort: EditText
    private lateinit var editDns: EditText
    private lateinit var switchIpv6: Switch
    private lateinit var editApps: EditText
    private lateinit var btnSave: Button

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContentView(R.layout.activity_settings)
        supportActionBar?.setDisplayHomeAsUpEnabled(true)
        supportActionBar?.setTitle(R.string.settings_title)

        editPhone = findViewById(R.id.editPhone)
        editPassword = findViewById(R.id.editPassword)
        editCentral = findViewById(R.id.editCentral)
        editRoom = findViewById(R.id.editRoom)
        editSocksPort = findViewById(R.id.editSocksPort)
        editDns = findViewById(R.id.editDns)
        switchIpv6 = findViewById(R.id.switchIpv6)
        editApps = findViewById(R.id.editApps)
        btnSave = findViewById(R.id.btnSave)

        // Cargar valores actuales.
        val s = MeshSettings.fromPrefs(this)
        editPhone.setText(s.phone)
        editPassword.setText(s.password)
        editCentral.setText(s.central)
        editRoom.setText(s.room)
        editSocksPort.setText(s.socksPort.toString())
        editDns.setText(s.remoteDns.joinToString(", "))
        switchIpv6.isChecked = s.ipv6Enabled
        editApps.setText(s.allowedApps.joinToString("\n"))

        // El número central es la pieza del protocolo: no editable por
        // accidente (longClick para desbloquear).
        editCentral.inputType = InputType.TYPE_NULL
        editCentral.setOnLongClickListener {
            editCentral.inputType = InputType.TYPE_CLASS_PHONE
            Toast.makeText(this, R.string.central_unlocked, Toast.LENGTH_SHORT).show()
            true
        }

        btnSave.setOnClickListener { save() }
    }

    private fun save() {
        val phone = editPhone.text.toString().trim()
        if (phone.length < 8) {
            editPhone.error = getString(R.string.err_phone)
            return
        }
        val central = editCentral.text.toString().trim()
        if (central.length < 8) {
            editCentral.error = getString(R.string.err_central)
            return
        }
        val port = editSocksPort.text.toString().trim().toIntOrNull() ?: MeshSettings.DEFAULT_SOCKS_PORT
        MeshSettings.apply(this, mapOf(
            MeshSettings.KEY_PHONE to phone,
            MeshSettings.KEY_PASSWORD to editPassword.text.toString(),
            MeshSettings.KEY_CENTRAL to central,
            MeshSettings.KEY_ROOM to editRoom.text.toString().trim().ifEmpty { MeshSettings.DEFAULT_ROOM },
            MeshSettings.KEY_SOCKS_PORT to port,
            MeshSettings.KEY_DNS to editDns.text.toString().trim().ifEmpty { MeshSettings.DEFAULT_DNS },
            MeshSettings.KEY_IPV6 to switchIpv6.isChecked,
            MeshSettings.KEY_ALLOWED_APPS to editApps.text.toString(),
        ))
        Toast.makeText(this, R.string.saved, Toast.LENGTH_SHORT).show()
        // Si la VPN corre con otra config, avisar que hace falta reiniciarla.
        if (TodusVpnService.instance != null) {
            Toast.makeText(this, R.string.need_restart, Toast.LENGTH_LONG).show()
        }
        finish()
    }

    override fun onSupportNavigateUp(): Boolean {
        finish()
        return true
    }
}
