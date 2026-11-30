// groupmesh.go — VPN sobre llamada grupal en MALLA v3.
//
//	                       ┌────────────────────────────────────────┐
//	                       │  SALA "vpn" (creada por el SERVIDOR)   │
//	                       │  número central: 5351430352            │
//	                       └────────────────────────────────────────┘
//
//	APK A ◄──── MALLA (TURN) ────► APK B        cada arista = 1 PeerConnection
//	  ▲                                ▲           · APK↔central: DataChannel
//	  │                              │               "vpn" = túnel tunnelproto
//	  │        MALLA (TURN)            │             · APK↔APK:    DataChannel
//	  └────────────┐   ┌───────────────┘               "mesh" = datos P2P
//	               ▼   ▼
//	           [ SERVIDOR central ] ──► Internet (exit node)
//
// El flujo replica una LLAMADA GRUPAL de toDus donde el que crea la sala es
// el SERVIDOR (se autentica con el número central 5351430352) y las APKs se
// UNEN a esa sala. La señalización de TODA la malla atraviesa el número
// central (XMPP full-duplex), pero los DATOS nunca pasan por el servidor:
// cada par conecta directo con cada par (TURN relay forzado), y el servidor
// solo es un par más de la malla —el exit node hacia Internet—.
//
// Protocolo XMPP (cuerpo del mensaje) contra el JID del número central:
//
//	APK → srv:  GJOIN:<room>:<phone>            unirse / latido de sala
//	srv → APK:  GWELCOME:{json}                  confirmación + pares actuales
//	srv → APK:  MPEER:{json}                     entró un par nuevo
//	srv → APK:  MPEERGONE:<phone>                salió un par
//	APK → srv:  MOFFER:<room>:<src>:<dst>:<sdp>  offer hacia dst (relay)
//	srv → dst:  MOFFER:<room>:<src>:<sdp>        offer relayada
//	APK → srv:  MANSWER:<room>:<src>:<dst>:<sdp> answer hacia dst (relay)
//	srv → dst:  MANSWER:<room>:<src>:<sdp>       answer relayada
//	APK → srv:  MLEFT:<room>:<phone>             salir de la sala
//
// Reglas de la malla (anti-glare, deterministas):
//
//  1. La PC túnel APK↔central SIEMPRE la ofrece la APK (el central es
//     answerer puro: reutiliza WebRtcTunnel → tunnelproto → Internet).
//  2. La PC entre dos APKs la ofrece el teléfono MENOR (orden léxico).
//  3. TURN forzado (ICETransportPolicy=Relay) en ambos extremos.
//  4. ICE vanilla: candidatos dentro del SDP (sin trickle).
package main

import (
	"encoding/json"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	todus "rtcvpn-server-go/internal/todus"
)

// meshHeartbeatTTL — un par que no señaliza en este tiempo es expulsado de
// la sala (la APK renueva con GJOIN cada 60 s).
const meshHeartbeatTTL = 5 * time.Minute

// MeshPeer — participante APK de una sala mesh.
type MeshPeer struct {
	Phone    string
	JoinedAt time.Time
	LastSeen time.Time

	mu        sync.Mutex
	tunnel    *WebRtcTunnel // PC central↔APK (exit node); nil hasta el 1er MOFFER
	announced bool          // MPEER ya avisado al resto (no re-notificar en latidos)
}

// MeshRoom — sala VPN mesh (la crea el servidor; los pares se unen).
type MeshRoom struct {
	ID        string
	Central   string // teléfono del servidor que señaliza la sala
	CreatedAt time.Time

	mu    sync.Mutex
	peers map[string]*MeshPeer
}

// MeshManager — gestiona las salas mesh del número central.
type MeshManager struct {
	Central string

	mu    sync.Mutex
	rooms map[string]*MeshRoom
	max   int // máximo de participantes por sala (0 = ilimitado)

	// sendTo — transporte de señalización hacia un teléfono. Inyectable para
	// tests; en producción usa la sesión XMPP del número central.
	sendTo func(toPhone, body string) error
}

// NewMeshManager crea el gestor. El número central debe estar en el pool.
func NewMeshManager(central string, max int) *MeshManager {
	m := &MeshManager{Central: central, rooms: map[string]*MeshRoom{}, max: max}
	m.sendTo = func(toPhone, body string) error {
		xmpp := pool.GetXmpp(m.Central)
		if xmpp == nil {
			return &meshErr{"sin sesión XMPP del número central"}
		}
		return xmpp.SendMessage(todus.BuildJID(toPhone), body)
	}
	return m
}

// ---------- tipos de mensajes JSON ----------

// MeshWelcome — cuerpo de GWELCOME:{json}.
type MeshWelcome struct {
	Room    string   `json:"room"`
	Central string   `json:"central"`
	Phone   string   `json:"phone"` // tu número (eco)
	Peers   []string `json:"peers"` // pares YA presentes (sin ti, sin central)
	Proto   int      `json:"proto"`
}

// MeshPeerEvent — cuerpo de MPEER:{json}.
type MeshPeerEvent struct {
	Room  string `json:"room"`
	Phone string `json:"phone"`
}

// ---------- sala ----------

func (m *MeshManager) findRoom(roomID string) *MeshRoom {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.rooms[roomID]
}

func (m *MeshManager) findOrCreateRoom(roomID string) *MeshRoom {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r, ok := m.rooms[roomID]; ok {
		return r
	}
	r := &MeshRoom{
		ID:        roomID,
		Central:   m.Central,
		CreatedAt: time.Now(),
		peers:     map[string]*MeshPeer{},
	}
	m.rooms[roomID] = r
	slog.Info("sala mesh creada por el servidor", "room", roomID, "central", m.Central)
	return r
}

// HandleJoin procesa GJOIN:<room>:<phone>. Idempotente: re-GJOIN = latido de
// sala (renueva LastSeen y devuelve el estado fresco sin re-notificar).
func (m *MeshManager) HandleJoin(roomID, apkPhone, viaPhone string) error {
	if viaPhone != m.Central {
		return &meshErr{"la sala mesh se señaliza contra el número central, no contra " + viaPhone}
	}
	if apkPhone == "" {
		return &meshErr{"GJOIN sin teléfono"}
	}
	if m.max > 0 {
		if r := m.findRoom(roomID); r != nil {
			r.mu.Lock()
			n := len(r.peers)
			_, ya := r.peers[apkPhone]
			r.mu.Unlock()
			if !ya && n >= m.max {
				return &meshErr{"sala llena (" + roomID + ", máx " + itoa(m.max) + ")"}
			}
		}
	}
	room := m.findOrCreateRoom(roomID)

	room.mu.Lock()
	if _, yaEsta := room.peers[apkPhone]; !yaEsta {
		room.peers[apkPhone] = &MeshPeer{
			Phone:    apkPhone,
			JoinedAt: time.Now(),
			LastSeen: time.Now(),
		}
	}
	peer := room.peers[apkPhone]
	peer.LastSeen = time.Now()
	primerIngreso := !peer.announced
	// Lista de pares sin el recién llegado y sin el central.
	peers := make([]string, 0, len(room.peers))
	for p := range room.peers {
		if p != apkPhone {
			peers = append(peers, p)
		}
	}
	room.mu.Unlock()
	sort.Strings(peers)

	wel, _ := json.Marshal(MeshWelcome{
		Room:    roomID,
		Central: m.Central,
		Phone:   apkPhone,
		Peers:   peers,
		Proto:   3,
	})
	if err := m.sendTo(apkPhone, "GWELCOME:"+string(wel)); err != nil {
		return err
	}
	slog.Info("GWELCOME enviado", "apk", apkPhone, "room", roomID, "pares", len(peers), "mesh", true)

	// Avisar al resto de la sala del par nuevo (SOLO la primera vez: los
	// re-GJOIN de latido no re-notifican).
	if primerIngreso {
		room.mu.Lock()
		peer.announced = true
		room.mu.Unlock()
		ev, _ := json.Marshal(MeshPeerEvent{Room: roomID, Phone: apkPhone})
		for _, p := range peers {
			if err := m.sendTo(p, "MPEER:"+string(ev)); err != nil {
				slog.Warn("MPEER send", "to", p, "err", err)
			}
		}
		if len(peers) > 0 {
			slog.Info("MPEER notificado", "nuevo", apkPhone, "pares_notificados", len(peers))
		}
	}
	return nil
}

// HandleLeft procesa MLEFT:<room>:<phone>: saca al par, cierra su túnel y
// avisa al resto.
func (m *MeshManager) HandleLeft(roomID, apkPhone string) error {
	room := m.findRoom(roomID)
	if room == nil {
		return nil // salir de sala inexistente: no es error
	}
	room.mu.Lock()
	peer, ok := room.peers[apkPhone]
	if ok {
		delete(room.peers, apkPhone)
	}
	resto := make([]string, 0, len(room.peers))
	for p := range room.peers {
		resto = append(resto, p)
	}
	vacia := len(room.peers) == 0
	room.mu.Unlock()

	if !ok {
		return nil
	}
	if peer.tunnel != nil {
		peer.tunnel.Close()
	}
	if vacia {
		m.mu.Lock()
		delete(m.rooms, roomID)
		m.mu.Unlock()
		slog.Info("sala mesh vacía y eliminada", "room", roomID)
	}
	for _, p := range resto {
		if err := m.sendTo(p, "MPEERGONE:"+apkPhone); err != nil {
			slog.Warn("MPEERGONE send", "to", p, "err", err)
		}
	}
	slog.Info("par salió de la sala mesh", "apk", apkPhone, "room", roomID, "resto", len(resto))
	return nil
}

// HandleOffer procesa MOFFER:<room>:<src>:<dst>:<sdp>.
//
//	dst == central → la PC del túnel (exit node): el servidor responde con
//	                 su propia MANSWER (WebRtcTunnel, DataChannel=túnel).
//	dst == otra APK → relay: MOFFER:<room>:<src>:<sdp> al JID de dst.
func (m *MeshManager) HandleOffer(roomID, src, dst, sdp, viaPhone string) error {
	if viaPhone != m.Central {
		return &meshErr{"MOFFER mesh fuera del número central"}
	}
	room := m.findRoom(roomID)
	if room == nil {
		return &meshErr{"sala " + roomID + " no existe (¿GJOIN primero?)"}
	}
	room.mu.Lock()
	peerSrc, okSrc := room.peers[src]
	_, okDst := room.peers[dst]
	esCentral := dst == m.Central
	room.mu.Unlock()
	if !okSrc {
		return &meshErr{"MOFFER de " + src + " que no está en la sala " + roomID}
	}
	peerSrc.LastSeen = time.Now()

	if esCentral {
		return m.answerTunnel(roomID, src, sdp)
	}
	if !okDst {
		return &meshErr{"MOFFER hacia " + dst + " que no está en la sala " + roomID}
	}
	relay := "MOFFER:" + roomID + ":" + src + ":" + sdp
	if err := m.sendTo(dst, relay); err != nil {
		return err
	}
	slog.Info("MOFFER relayada", "de", src, "para", dst, "room", roomID, "sdp_len", len(sdp))
	return nil
}

// answerTunnel crea el túnel del exit node para la APK src y responde su
// MOFFER con la MANSWER del central (candidatos ya reunidos, vanilla ICE).
func (m *MeshManager) answerTunnel(roomID, apkPhone, sdp string) error {
	turn := pool.TurnOf(m.Central)
	if turn == nil {
		return &meshErr{"sin TURN creds del número central"}
	}
	room := m.findRoom(roomID)
	if room == nil {
		return &meshErr{"sala " + roomID + " no existe"}
	}
	room.mu.Lock()
	peer := room.peers[apkPhone]
	room.mu.Unlock()
	if peer == nil {
		return &meshErr{"participante " + apkPhone + " no está en la sala"}
	}

	// Re-MOFFER (rellamada): cerrar el túnel anterior.
	peer.mu.Lock()
	if peer.tunnel != nil {
		slog.Info("cerrando túnel mesh anterior para re-MOFFER", "apk", apkPhone)
		peer.tunnel.Close()
		peer.tunnel = nil
	}
	peer.mu.Unlock()

	tunnel, err := NewAnswerer(turn)
	if err != nil {
		return err
	}
	answer, err := tunnel.ProcessOffer(sdp)
	if err != nil {
		tunnel.Close()
		return err
	}
	// MANSWER del central hacia la APK (mismo formato relayado).
	resp := "MANSWER:" + roomID + ":" + m.Central + ":" + answer
	if err := m.sendTo(apkPhone, resp); err != nil {
		tunnel.Close()
		return err
	}
	peer.mu.Lock()
	peer.tunnel = tunnel
	peer.mu.Unlock()
	slog.Info("MANSWER (túnel central) enviada", "apk", apkPhone, "room", roomID, "sdp_len", len(answer))

	// Vigilar la apertura del DataChannel del túnel.
	go func() {
		if !tunnel.WaitDataChannelOpen(30 * time.Second) {
			slog.Warn("túnel mesh: DataChannel no abrió a tiempo", "apk", apkPhone, "room", roomID)
			return // NO expulsar: puede seguir en la malla APK↔APK
		}
		slog.Info("túnel mesh ACTIVO (exit node)", "apk", apkPhone, "room", roomID,
			"turn_user", turn.Username)
	}()

	// Cierre del DC: solo log (la APK decide re-negociar o salir).
	tunnel.OnClosed(func() {
		slog.Info("túnel mesh cerrado", "apk", apkPhone, "room", roomID)
	})
	return nil
}

// HandleAnswer procesa MANSWER:<room>:<src>:<dst>:<sdp>: relay hacia dst.
// (dst == central no ocurre: el central nunca es offerer.)
func (m *MeshManager) HandleAnswer(roomID, src, dst, sdp, viaPhone string) error {
	if viaPhone != m.Central {
		return &meshErr{"MANSWER mesh fuera del número central"}
	}
	if dst == m.Central {
		slog.Warn("MANSWER hacia el central ignorada (el central es answerer)", "de", src)
		return nil
	}
	room := m.findRoom(roomID)
	if room == nil {
		return &meshErr{"sala " + roomID + " no existe"}
	}
	room.mu.Lock()
	_, okSrc := room.peers[src]
	_, okDst := room.peers[dst]
	room.mu.Unlock()
	if !okSrc || !okDst {
		return &meshErr{"MANSWER con src/dst fuera de la sala " + roomID}
	}
	relay := "MANSWER:" + roomID + ":" + src + ":" + sdp
	if err := m.sendTo(dst, relay); err != nil {
		return err
	}
	slog.Info("MANSWER relayada", "de", src, "para", dst, "room", roomID, "sdp_len", len(sdp))
	return nil
}

// Sweep expulsa pares sin latido y devuelve (expulsados, porSala).
// Lo llama un ticker periódico desde main.
func (m *MeshManager) Sweep() (int, int) {
	expulsados := 0
	salas := 0
	m.mu.Lock()
	ids := make([]string, 0, len(m.rooms))
	for id := range m.rooms {
		ids = append(ids, id)
	}
	m.mu.Unlock()

	for _, id := range ids {
		room := m.findRoom(id)
		if room == nil {
			continue
		}
		salas++
		var fuera []string
		room.mu.Lock()
		for p, peer := range room.peers {
			if time.Since(peer.LastSeen) > meshHeartbeatTTL {
				fuera = append(fuera, p)
			}
		}
		for _, p := range fuera {
			delete(room.peers, p)
		}
		resto := make([]string, 0, len(room.peers))
		for p := range room.peers {
			resto = append(resto, p)
		}
		vacia := len(room.peers) == 0
		room.mu.Unlock()

		for _, p := range fuera {
			expulsados++
			room.peersTunnelClose(p)
			slog.Warn("par expulsado por inactividad", "apk", p, "room", id)
			for _, r := range resto {
				m.sendTo(r, "MPEERGONE:"+p)
			}
		}
		if vacia {
			m.mu.Lock()
			delete(m.rooms, id)
			m.mu.Unlock()
			slog.Info("sala mesh vacía y eliminada", "room", id)
		}
	}
	return expulsados, salas
}

// peersTunnelClose cierra el túnel de un par (helper de Sweep).
func (r *MeshRoom) peersTunnelClose(phone string) {
	r.mu.Lock()
	peer := r.peers[phone]
	r.mu.Unlock()
	if peer != nil {
		peer.mu.Lock()
		t := peer.tunnel
		peer.mu.Unlock()
		if t != nil {
			t.Close()
		}
	}
}

// ---------- estado / diagnóstico ----------

// MeshPeerStatus — vista JSON de un par.
type MeshPeerStatus struct {
	Phone       string    `json:"phone"`
	JoinedAt    time.Time `json:"joined_at"`
	LastSeen    time.Time `json:"last_seen"`
	TunnelUp    bool      `json:"tunnel_up"`
	OpenStreams int       `json:"open_streams,omitempty"`
	Announced   bool      `json:"announced"`
}

// MeshRoomStatus — vista JSON de una sala mesh.
type MeshRoomStatus struct {
	ID        string           `json:"room"`
	Central   string           `json:"central"`
	CreatedAt time.Time        `json:"created_at"`
	Peers     []MeshPeerStatus `json:"peers"`
}

// Status devuelve el estado de todas las salas mesh.
func (m *MeshManager) Status() []MeshRoomStatus {
	m.mu.Lock()
	ids := make([]string, 0, len(m.rooms))
	for id := range m.rooms {
		ids = append(ids, id)
	}
	m.mu.Unlock()

	out := make([]MeshRoomStatus, 0, len(ids))
	for _, id := range ids {
		room := m.findRoom(id)
		if room == nil {
			continue
		}
		st := MeshRoomStatus{ID: room.ID, Central: room.Central, CreatedAt: room.CreatedAt}
		room.mu.Lock()
		for _, p := range room.peers {
			p.mu.Lock()
			ps := MeshPeerStatus{
				Phone:     p.Phone,
				JoinedAt:  p.JoinedAt,
				LastSeen:  p.LastSeen,
				TunnelUp:  p.tunnel != nil && p.tunnel.WaitDataChannelOpen(0),
				Announced: p.announced,
			}
			if p.tunnel != nil {
				ps.OpenStreams = p.tunnel.OpenStreams()
			}
			p.mu.Unlock()
			st.Peers = append(st.Peers, ps)
		}
		room.mu.Unlock()
		out = append(out, st)
	}
	return out
}

// ---------- errores ----------

type meshErr struct{ msg string }

func (e *meshErr) Error() string { return e.msg }

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}

// ParseMeshMsg4 parsea "PFX:<a>:<b>:<c>:<resto_con_dos_puntos>" (MOFFER/MANSWER).
func ParseMeshMsg4(msg, pfx string) (a, b, c, resto string, ok bool) {
	if !strings.HasPrefix(msg, pfx+":") {
		return "", "", "", "", false
	}
	parts := strings.SplitN(msg[len(pfx)+1:], ":", 4)
	if len(parts) != 4 {
		return "", "", "", "", false
	}
	return parts[0], parts[1], parts[2], parts[3], true
}

// ParseMeshMsg2 parsea "PFX:<a>:<b>" (GJOIN/MLEFT).
func ParseMeshMsg2(msg, pfx string) (a, b string, ok bool) {
	if !strings.HasPrefix(msg, pfx+":") {
		return "", "", false
	}
	parts := strings.SplitN(msg[len(pfx)+1:], ":", 2)
	if len(parts) != 2 {
		return "", "", false
	}
	return parts[0], parts[1], true
}
