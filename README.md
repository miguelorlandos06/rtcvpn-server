# RTCVPN Server (Go)

Servidor de túnel WebRTC sobre toDus XMPP + TURN forzado.

## Protocolo v2 — señalización 100% XMPP

La APK **no usa HTTP contra el servidor** (ni descubre ninguna IP). Flujo
completo desde el botón de encender de la app:

1. La APK conecta su propia sesión XMPP a `im.todus.cu:1756` (JWT toDus).
2. La APK envía `CALL:<apk_phone>` por XMPP al **número del servidor**.
3. El pool asigna un teléfono libre y responde
   `ACCEPT:{"server_phone":"...","server_jid":"...","turn":{...}}`.
   Si los 4 canales están ocupados responde `BUSY:{"position":N}` y luego
   notifica `CHANNEL_FREE:<phone>` cuando queda uno libre.
4. La APK crea la PeerConnection (TURN forzado, `iceTransportPolicy=RELAY`)
   y envía `OFFER:<sdp>` al JID asignado; el servidor responde
   `ANSWER:<sdp>`.
5. TURN + DataChannel abren el túnel: frames
   `[tipo:1][stream_id:4 BE][len:2 BE][payload]` (OPEN/OPENED/DATA/CLOSE/
   ERR/PING/PONG) — ver `tunnel_protocol.go`.

Como el TURN siempre está forzado, el servidor solo necesita conexiones
**salientes** (im.todus.cu + TURN de toDus): puede correr en cualquier
runner/VM sin IP estable ni puertos de entrada.

## Compilar
```bash
go build -o rtcvpn-server .
```

## Ejecutar
```bash
./rtcvpn-server --phones 5350256349,5350155246,5351417372,5351430352 --port 8080
```

## HTTP API (solo diagnóstico local; la APK no la usa)
- POST /connect {"apk_phone":"53XXX"} → asigna teléfono libre + TURN creds
- POST /disconnect {"server_phone":"..."} → libera teléfono
- GET /status → estado del pool
- GET /health → ok

## GitHub Actions
El workflow se auto-relanza cada 5 horas usando GH_TOKEN como secret. La APK
ya no lee la rama `server-ip` (quedó obsoleta con el protocolo v2).

---

## Llamadas grupales (SFU) — NUEVO

Además de los túneles VPN 1:1, el servidor ahora soporta **salas de llamada
grupal** estilo SFU (Selective Forwarding Unit): N participantes, cada uno con
UNA sola PeerConnection contra el servidor, que reenvía el audio
(RTP pass-through, sin transcodificar) y repite los mensajes del DataChannel
a todos los demás.

**La señalización de toda la sala puede atravesar UN solo teléfono del pool**
(el *bridge* por el que entró el `GCALL`): XMPP es full-duplex y las salas no
consumen slots del pool, así que **el tamaño de la sala no está limitado por
la cantidad de números del pool** (sí por `--group-max` y por el ancho de banda
del TURN). El pool sigue siendo exclusivo para los túneles VPN 1:1.

### Protocolo grupal (XMPP, sin ambigüedades)

    APK → srv:  GCALL:<apk>:<room>              unirse / recuperar estado
    srv → APK:  GACCEPT:{json} | GBUSY:{json}
    APK → srv:  GOFFER:<room>:<apk>:<sdp>       offer inicial del participante
    srv → APK:  GANSWER:<room>:<sdp>            answer inicial
    srv → APK:  ROFFER:<room>:<sdp>             renegociación (nueva pista)
    APK → srv:  RANSWER:<room>:<apk>:<sdp>      answer de renegociación
    srv → APK:  GJOINED:{json} | GLEFT:{json}
    APK → srv:  GLEFT:<room>:<apk>              salir

DataChannel de grupo (JSON): `{"type":"chat","from":"53...","body":"..."}` y
avisos `{"type":"track","from":"53..."}`. Cuando entra el audio de un
participante nuevo, el servidor redistribuye las pistas existentes con
renegociación iniciada por él (patrón clásico de Jitsi/LiveKit), serializada
por un worker por participante.

### Correr

```bash
./rtcvpn-server --phones 5350155246,... --port 8080 --group-max 6
curl localhost:8080/rooms    # salas activas (diagnóstico)
```

### Herramientas de prueba (cmd/)

- `cmd/gclient` — cliente APK simulado. `--mode group` (llamada grupal con
  micrófono sintético PCMU + chat + verificación) y `--mode tunnel`
  (regresión del túnel VPN: hace un GET HTTP a través del túnel).
- `cmd/meshtest` — PoC de **malla completa** entre 4 números sin servidor:
  señalización XMPP 1:1 (`MOFFER`/`MANSWER`), 6 PCs, 12 asignaciones TURN,
  chat + audio bidireccionales por par.
- `cmd/turnalloc` — mide cuántas asignaciones TURN aguanta un username.

### Resultados medidos (2026-11-30, números reales)

| Prueba | Resultado |
|---|---|
| Túnel VPN 1:1 (regresión) | HTTP 200 OK a través del túnel (example.com) |
| Turnalloc 10 asignaciones por usuario | 10/10 OK (sin límite aparente) |
| Llamada grupal SFU, 3 participantes por 1 número | chat 2/2 y audio 2/2 en los 3 clientes (~2.100-3.500 pkt RTP por par) |
| Malla 4 participantes (6 PCs, 12 TURN) | chat y audio bidireccionales en 6/6 pares (hasta ~5.800 pkt por dirección) |

### Notas técnicas importantes (lecciones de la implementación)

- pion: `webrtc.NewAPI()` SIN `WithMediaEngine` deja el MediaEngine vacío
  (sin códecs) → no hay receivers y `OnTrack` nunca dispara. Usar
  `RegisterDefaultCodecs()` + `RegisterDefaultInterceptors()`.
- En un SFU answerer, `AddTrack` puede REUTILIZAR el transceptor recvonly del
  micrófono del cliente; el cliente entonces nunca ve la pista como entrante.
  Usar `AddTransceiverFromTrack` (m-line nuevo por pista).
- Serializar TODA la señalización de cada participante (answer inicial y
  renegociaciones) en un mismo worker: sin eso hay carreras
  `InvalidModificationError` y answers sin candidatos.
- El TURN de toDus (152.207.206.92:3478, coturn) tolera 10+ asignaciones por
  username; las credenciales (REST, TTL 1 h) limitan asignaciones NUEVAS, no
  las vivas (se refrescan).

---

## VPN sobre LLAMADAS GRUPALES en MALLA v3 — NUEVO (DataChannel mesh)

El objetivo pedido: **el sistema DataChannel funciona a través de llamadas
grupales, por MALLA entre los pares, no mediante el servidor**. El servidor
se autentica con el **número central `5351430352`**, **crea la sala de
llamada grupal** y las APKs **se unen** a ella.

```
                        ┌────────────────────────────────────────┐
                        │  SALA "vpn" (creada por el SERVIDOR)   │
                        │  número central: 5351430352            │
                        └────────────────────────────────────────┘

  APK A ◄──── MALLA (TURN) ────► APK B        cada arista = 1 PeerConnection
    ▲                                ▲           · APK↔central: DataChannel
    │                              │               "vpn" = túnel tunnelproto
    │        MALLA (TURN)            │             · APK↔APK:    DataChannel
    └────────────┐   ┌───────────────┘               "mesh" = datos P2P
                 ▼   ▼
             [ SERVIDOR central ] ──► Internet (exit node)
```

- **La señalización** de TODA la malla atraviesa el número central (XMPP
  full-duplex); **los DATOS nunca pasan por el servidor**: cada par conecta
  directo con cada par (TURN relay forzado) y el servidor es un par más de
  la malla —el *exit node* hacia Internet—.
- **TURN forzado** (`iceTransportPolicy=RELAY`) en ambos extremos: el
  servidor sigue necesitando solo conexiones salientes.
- **ICE vanilla**: candidatos dentro del SDP (sin trickle).

### Protocolo de señalización (contra el JID del número central)

```
APK → srv:  GJOIN:<room>:<phone>            unirse / latido de sala
srv → APK:  GWELCOME:{json}                  confirmación + pares actuales
srv → APK:  MPEER:{json}                     entró un par nuevo
srv → APK:  MPEERGONE:<phone>                salió un par
APK → srv:  MOFFER:<room>:<src>:<dst>:<sdp>  offer hacia dst (relay)
srv → dst:  MOFFER:<room>:<src>:<sdp>        offer relayada
APK → srv:  MANSWER:<room>:<src>:<dst>:<sdp> answer hacia dst (relay)
srv → dst:  MANSWER:<room>:<src>:<sdp>       answer relayada
APK → srv:  MLEFT:<room>:<phone>             salir de la sala
```

### Reglas de la malla (anti-glare, deterministas)

1. La PC túnel APK↔central **siempre la ofrece la APK** (el central es
   answerer puro: reutiliza `WebRtcTunnel` → tunnelproto → Internet).
2. La PC entre dos APKs la ofrece el **teléfono menor** (orden léxico).
3. TURN forzado en todas las PCs.
4. Latido `GJOIN` cada 60 s; el servidor expulsa pares con más de 5 min
   sin señalar (`--mesh-max` pares por sala, 0 = ilimitado).

### Login de la APK: phone + password

La APK obtiene el token con el login **protobuf v2** del toDus-SDK
(`sf(1,phone) + sf(2,password) + sf(3,nonce150) + sf(4,"30102")` contra
`auth.todus.cu/v2/auth/token`). Si la cuenta no valida password, cae
automáticamente al login de solo-número (secreto universal). El servidor
implementa ambos (`LoginWithPassword` / `LoginWithPhoneOnly` /
`LoginWithPhoneOrPassword` en `internal/todus`).

### Ejecución

```bash
# El número central debe estar en --phones (por defecto 5351430352).
./rtcvpn-server --phones 5350256349,5350155246,5351417372,5351430352 \
                --central 5351430352 --mesh-max 8 --port 8080
```

### Diagnóstico

- `GET /rooms` ahora incluye `mesh_rooms` (pares, túnel activo, streams
  abiertos por par) y el `central`.
- `GET /status`, `GET /health` sin cambios.

### Herramientas de prueba

```bash
# Regresión del túnel 1:1 (CALL/OFFER/ANSWER + HTTP por el túnel):
gclient --phone <apk> --server-phone <pool> --mode tunnel

# VPN grupal estilo SFU (GCALL, legacy):
gclient --phone <apk> --server-phone <central> --mode groupvpn --room vpn

# MALLA v3 (el flujo de la APK nueva): login phone(+password) → GJOIN →
# túnel al central (HTTP GET + DNS UDP + PING/PONG) → malla de pares:
gclient --phone <apk> --server-phone 5351430352 --mode mesh --room vpn \
        [--password <pass>] [--fetch http://example.com:80/]

go test ./...   # tests unitarios del MeshManager (sala/relay/sweep/límites)
```

### Notas de operación (válido también para la malla)

- Si el MISMO número mantiene la app oficial de toDus abierta en otro
  dispositivo, el enrutamiento XMPP puede oscilar entre sesiones: la APK
  usa un resource propio (`md5(phone)_TodusVPN`), re-intenta el `GJOIN`
  (3 veces) y late cada 60 s, así que un mensaje perdido solo retrasa.
- Las credenciales TURN caducan a la hora: las PCs vivas se refrescan
  solas; las nuevas usan creds frescas (revalidación del pool).
