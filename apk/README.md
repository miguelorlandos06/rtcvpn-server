# RTCVPN APK — VPN en malla sobre llamadas grupales de toDus (Kotlin nativo)

APK **nativa de Kotlin** (sin Flutter) que monta una VPN de sistema (interfaz
TUN) sobre las **llamadas grupales de toDus**. La app se une a la sala grupal
`vpn` creada por el servidor —autenticado con el **número central
`5351430352`**— y negocia WebRTC por señalización XMPP:

- **DataChannel `"vpn"`** — túnel al número central (exit node → Internet):
  frames binarios `tunnelproto` (OPEN/DATA/CLOSE/…). La APK siempre es la
  oferente de esta PeerConnection.
- **DataChannels `"mesh"`** — enlaces P2P directos entre participantes
  (topología malla, una PC por par): los datos entre APKs **nunca atraviesan
  el servidor**, que solo crea la sala, señaliza (relay de SDP) y actúa como
  exit node.
- **TURN forzado** en todas las PeerConnections
  (`iceTransportsType = RELAY`): solo conexiones salientes, sin IP pública ni
  puertos de entrada. Las credenciales se piden por IQ a `tturn@im.todus.cu`
  (espacio `todus:turn:cred`). ICE *vanilla*: candidatos dentro del SDP.
- **Latidos**: XMPP cada 25 s (toDus corta sesiones silenciosas) y `GJOIN` de
  sala cada 60 s; watchdogs reintegran pares caídos.

El token de toDus se obtiene solo con **teléfono + contraseña** (login
protobuf v2 contra `auth.todus.cu/v2/auth/token`, con fallback automático al
login de solo-número si la cuenta no valida password).

## Arquitectura

| Archivo (`app/src/main/java/cu/todus/relayvpn/`) | Papel |
|---|---|
| `mesh/WebRtcMesh.kt` | Motor de la malla: login → XMPP → TURN → `GJOIN`/`GWELCOME` → PC del túnel al central + PCs P2P entre pares, latidos y watchdogs |
| `mesh/TodusXmpp.kt` | Cliente XMPP TLS `im.todus.cu:1756` (namespaces ofuscados del protocolo), latido cada 25 s, IQ de credenciales TURN |
| `mesh/TodusAuth.kt` | Login toDus: `POST auth.todus.cu/v2/auth/token` (protobuf phone+password → JWT; fallback solo-número) |
| `mesh/SocksTunnelServer.kt` | SOCKS5 local `127.0.0.1:1080`: traduce la pila TUN a flujos `tunnelproto` por el DataChannel `"vpn"` |
| `mesh/TunnelProto.kt` | Framing binario `[type:1][stream_id:4][len:2][payload]` — espejo exacto de `internal/tunnelproto` del servidor Go |
| `mesh/MeshSettings.kt` | Ajustes persistidos (SharedPreferences): teléfono, contraseña, central, sala, SOCKS, DNS, IPv6, lista blanca de apps |
| `vpn/TodusVpnService.kt` | `VpnService` en primer plano (specialUse en Android 14+), wakelock y notificación |
| `vpn/VpnEngine.kt`, `vpn/TcpStack.kt`, `vpn/UdpTunnel.kt`, `vpn/Ip.kt` | Motor TUN: pila TCP propia, túnel UDP y parseo IPv4/IPv6 |
| `MainActivity.kt` | Pantalla principal: estado, conectar/desconectar, estadísticas en vivo y lista de pares |
| `SettingsActivity.kt` | Ajustes: número, contraseña, central (bloqueado; long-click para desbloquear), sala, SOCKS, DNS, IPv6, apps |
| `LogActivity.kt`, `AppLog.kt`, `VpnStats.kt` | Visor de registro en memoria y contadores en vivo |

Tráfico de salida: `apps → TUN → TcpStack/UdpTunnel → SOCKS5 local →
tunnelproto → DataChannel "vpn" → central → Internet`.

## Señalización (contra el JID del número central)

```
APK → srv:  GJOIN:<room>:<phone>            unirse / latido (60 s)
srv → APK:  GWELCOME:{json}                  confirmación + pares actuales
srv → APK:  MPEER:{json} / MPEERGONE:<tel>   entró/salió un par
APK → srv:  MOFFER:<room>:<src>:<dst>:<sdp>  offer hacia dst (el servidor la reenvía)
APK → srv:  MANSWER:<room>:<src>:<dst>:<sdp> answer hacia dst (reenviada)
APK → srv:  MLEFT:<room>:<phone>             salir de la sala
```

Reglas anti-glare: la PC del túnel la ofrece siempre la APK (el central es
answerer puro); entre dos APKs ofrece el teléfono menor (orden léxico).

## Compilar

Requisitos: **JDK 17+** y Android SDK (`platforms;android-35`,
`build-tools;34.0.0`). Gradle 8.9 · AGP 8.7.3 · Kotlin 1.9.24.

```bash
cd android
./gradlew :app:assembleRelease
# → app/build/outputs/apk/release/app-release.apk (solo armeabi-v7a)
./gradlew :app:test    # 7 tests de unidad (TunnelProto)
```

- `applicationId` `cu.todus.relayvpn` · `minSdk 26` (Android 8.0) ·
  `targetSdk 34` · `versionName 1.0.0-mesh` · solo `armeabi-v7a`.
- La firma release usa `app/release.jks` + `app/keystore.properties`
  (**gitignored**, no versionados). Es el **mismo keystore** de la versión
  anterior, así que la APK se instala como actualización directa.

## Uso

1. Arranca el servidor (`workflow` *RTCVPN Server* en GitHub Actions): crea la
   sala grupal con el número central.
2. En la app: **Ajustes** → tu número de teléfono y tu contraseña de toDus
   (el token se obtiene solo; central `5351430352` ya viene por defecto).
3. **Conectar** → acepta el diálogo de VPN del sistema. La app hace login,
   se une a la sala del servidor y levanta túnel + malla.

El código fuente completo de la APK vive en este repo bajo `apk/android/`.
