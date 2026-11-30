package cu.todus.relayvpn

import android.os.Bundle
import android.widget.Button
import android.widget.TextView
import androidx.appcompat.app.AppCompatActivity
import androidx.swiperefreshlayout.widget.SwipeRefreshLayout

/**
 * Registro en vivo del motor mesh (búfer circular de AppLog): mismo flujo
 * de diagnóstico que el log del servidor.
 */
class LogActivity : AppCompatActivity() {

    private lateinit var logText: TextView
    private lateinit var swipe: SwipeRefreshLayout

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContentView(R.layout.activity_log)
        supportActionBar?.setDisplayHomeAsUpEnabled(true)
        supportActionBar?.setTitle(R.string.log_title)

        logText = findViewById(R.id.logText)
        swipe = findViewById(R.id.swipe)
        findViewById<Button>(R.id.btnClear).setOnClickListener {
            AppLog.clear()
            render()
        }
        swipe.setOnRefreshListener {
            render()
            swipe.isRefreshing = false
        }
        render()
    }

    override fun onResume() {
        super.onResume()
        render()
    }

    private fun render() {
        val lines = AppLog.snapshot()
        logText.text = if (lines.isEmpty()) getString(R.string.log_empty) else lines.joinToString("\n")
    }

    override fun onSupportNavigateUp(): Boolean {
        finish()
        return true
    }
}
